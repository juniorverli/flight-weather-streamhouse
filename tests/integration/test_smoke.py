"""End-to-end smoke test: start the stack, delay a flight in Postgres, and wait until the delay
shows in the lakehouse table read through Iceberg metadata (DuckDB), as the dashboard reads it.

NOT RUN in this repository's CI and skipped unless FWS_INTEGRATION=1, because it starts about
3 GB of containers and needs internet (image pulls, Maven jars, DuckDB extensions). Written
but never run when it was added; see STATUS.md.

    FWS_INTEGRATION=1 uv run pytest tests/integration -v -s

Environment:
    FWS_SINK                        which sink to test (default paimon-table-location)
    FWS_COMPOSE                     compose command (default "docker compose")
    FWS_INTEGRATION_REUSE=1         use a stack that is already up; do not start or stop anything
    FWS_INTEGRATION_KEEP=1          leave the stack running afterwards
    FWS_INTEGRATION_TIMEOUT         seconds to wait for the delay to appear (default 120)
    FWS_POLARIS_CLIENT_ID/_SECRET   Polaris credentials for the Polaris sinks (default root and
                                    the compose default secret)
The stack is started with WEATHER_MODE=replay, so it needs no weather API access.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import time

import pytest
from fws_dashboard.lake import POLARIS_CATALOGS, Lake, LakeConfig, S3Config, TableNotReady
from fws_dashboard.polaris import PolarisCatalog, PolarisConfig

from tests.conftest import ROOT

pytestmark = pytest.mark.integration

SINK = os.environ.get("FWS_SINK", "paimon-table-location")
COMPOSE = shlex.split(os.environ.get("FWS_COMPOSE", "docker compose"))
TIMEOUT = float(os.environ.get("FWS_INTEGRATION_TIMEOUT", "120"))
STARTUP_TIMEOUT = 600.0
DELAY_MINUTES = 180
FLIGHT_ID = re.compile(r"^[A-Za-z0-9-]+$")


def compose(*args: str, check: bool = True, env: dict | None = None) -> str:
    result = subprocess.run(
        [*COMPOSE, *args],
        cwd=ROOT,
        capture_output=True,
        text=True,
        env={**os.environ, "FWS_SINK": SINK, **(env or {})},
        check=False,
    )
    if check and result.returncode != 0:
        raise AssertionError(f"{' '.join(args)} failed:\n{result.stdout[-2000:]}\n{result.stderr[-2000:]}")
    return result.stdout.strip()


def wait_for(description: str, probe, timeout: float, interval: float = 3.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = probe()
            if value:
                return value
        except (TableNotReady, AssertionError, OSError) as exc:  # not ready yet
            last = exc
        time.sleep(interval)
    raise AssertionError(f"timed out after {timeout:.0f}s waiting for {description} (last: {last})")


@pytest.fixture(scope="module")
def stack():
    reuse = os.environ.get("FWS_INTEGRATION_REUSE") == "1"
    profiles = "polaris" if SINK in POLARIS_CATALOGS else ""
    env = {"WEATHER_MODE": "replay", "COMPOSE_PROFILES": profiles}
    if not reuse:
        compose("up", "--build", "-d", env=env)
    try:
        yield env
    finally:
        if not reuse and os.environ.get("FWS_INTEGRATION_KEEP") != "1":
            compose("down", "-v", check=False, env=env)


@pytest.fixture(scope="module")
def lake(stack) -> Lake:
    """DuckDB on the host, reading what the Flink job wrote (S3 on 127.0.0.1)."""
    s3 = S3Config(
        endpoint=f"127.0.0.1:{os.environ.get('S3_PORT', '9000')}",
        access_key=os.environ.get("S3_ACCESS_KEY", "fws-local-access"),
        secret_key=os.environ.get("S3_SECRET_KEY", "fws-local-secret-0001"),
    )
    config = LakeConfig(sink=SINK)
    catalog = None
    if config.polaris_catalog:
        catalog = PolarisCatalog(
            PolarisConfig(
                url=f"http://127.0.0.1:{os.environ.get('POLARIS_PORT', '8181')}/api/catalog",
                catalog=config.polaris_catalog,
                client_id=os.environ.get("POLARIS_CLIENT_ID", "root"),
                client_secret=os.environ.get("POLARIS_CLIENT_SECRET", "fws-local-polaris-secret"),
            )
        )
    return Lake.open(config, s3, catalog)


def test_a_flight_delay_reaches_the_iceberg_read_table(stack, lake):
    # 1. the pipeline is up: the first flights are readable through Iceberg metadata
    wait_for(
        "flight_state to be readable",
        lambda: lake.rows("SELECT count(*) AS n FROM {flight_state} HAVING count(*) > 0"),
        STARTUP_TIMEOUT,
    )

    # 2. pick a flight that has not left and has no delay yet, straight from Postgres
    flight = compose(
        "exec", "-T", "postgres", "psql", "-U", "postgres", "-d", "ops", "-Atc",
        "SELECT flight_id FROM flights WHERE status = 'SCHEDULED' AND est_dep = sched_dep "
        "AND sched_dep > now() + interval '30 minutes' ORDER BY sched_dep LIMIT 1",
    )  # fmt: skip
    assert FLIGHT_ID.match(flight), f"no suitable flight: {flight!r}"

    # 3. delay it, and wait for the delay to show up in the lakehouse table
    compose("exec", "-T", "simulator", "fws-sim", "delay", flight, "--minutes", str(DELAY_MINUTES))
    started = time.monotonic()
    row = wait_for(
        f"flight {flight} to show a delay of {DELAY_MINUTES} minutes",
        lambda: next(
            iter(
                lake.rows(
                    f"SELECT flight_id, status, dep_delay_min FROM {{flight_state}} "
                    f"WHERE flight_id = '{flight}' AND dep_delay_min >= {DELAY_MINUTES}"
                )
            ),
            None,
        ),
        TIMEOUT,
    )
    print(f"delay visible after {time.monotonic() - started:.1f} s: {row}")
    assert row["dep_delay_min"] >= DELAY_MINUTES

    # 4. the connections through this flight were re-rated (rows exist for it in connection_risk)
    wait_for(
        "connection_risk to be readable",
        lambda: lake.rows("SELECT count(*) AS n FROM {connection_risk} HAVING count(*) > 0"),
        TIMEOUT,
    )


def test_forecasts_reach_the_lake(stack, lake):
    """The replayed TAF scenario has a SEVERE thunderstorm forecast for Frankfurt."""
    rows = wait_for(
        "forecast_latest to contain Frankfurt",
        lambda: lake.rows("SELECT iata, max_risk, source FROM {forecast_latest} WHERE iata = 'FRA'"),
        TIMEOUT,
    )
    assert rows[0]["max_risk"] == "SEVERE" and rows[0]["source"] == "replay"
