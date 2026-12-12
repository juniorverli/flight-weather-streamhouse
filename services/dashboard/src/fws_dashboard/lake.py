"""DuckDB access to the Paimon tables through their Iceberg metadata. Read-only by construction:
an in-memory DuckDB, S3 credentials that should only be able to read, and SELECT statements only."""

from __future__ import annotations

import logging
import os
import threading
from collections.abc import Callable
from dataclasses import dataclass

import duckdb

log = logging.getLogger("fws.dashboard")

# ---- queries ---------------------------------------------------------------------------------
# {flight_state}, {flight_impact}, ... are replaced with a table expression, e.g.
# iceberg_scan('s3://warehouse/paimon/streamhouse.db/flight_state').

FLIGHTS_AT_RISK = """
SELECT s.flight_no, s.origin, s.destination, s.status, s.gate,
       s.sched_dep, s.est_dep, s.dep_delay_min,
       s.origin_wx_risk, s.origin_hazards, s.dest_wx_risk, s.dest_hazards, s.weather_score,
       COALESCE(i.pax_booked, 0) AS pax_booked,
       COALESCE(i.connections_high, 0) AS connections_high,
       COALESCE(i.connections_medium, 0) AS connections_medium
FROM {flight_state} s
LEFT JOIN {flight_impact} i USING (flight_id)
WHERE s.status NOT IN ('ARRIVED', 'DEPARTED')
  AND (s.status = 'CANCELLED' OR s.weather_score >= 1 OR s.dep_delay_min >= 30
       OR COALESCE(i.connections_high, 0) > 0)
ORDER BY COALESCE(i.connections_high, 0) DESC, s.weather_score DESC, s.dep_delay_min DESC,
         s.est_dep
LIMIT {limit}
"""

PASSENGERS_TO_REBOOK = """
SELECT passenger_name, loyalty_tier, booking_id, connection_airport,
       inbound_flight_no, inbound_status, outbound_flight_no, outbound_status,
       scheduled_connection_min, expected_connection_min, risk_reasons
FROM {connection_risk}
WHERE risk_level = 'HIGH'
ORDER BY CASE loyalty_tier WHEN 'GOLD' THEN 0 WHEN 'SILVER' THEN 1 ELSE 2 END,
         expected_connection_min, passenger_name
LIMIT {limit}
"""

WEATHER = """
SELECT iata, icao, obs_time, weather_risk, hazards, visibility_m, wind_kt, gust_kt,
       ceiling_ft, flight_category, source
FROM {weather_latest}
ORDER BY CASE weather_risk WHEN 'SEVERE' THEN 0 WHEN 'MODERATE' THEN 1 ELSE 2 END, iata
"""

SUMMARY = """
SELECT
  (SELECT count(*) FROM {flight_state} WHERE status NOT IN ('ARRIVED', 'DEPARTED')) AS open_flights,
  (SELECT count(*) FROM {flight_state}
     WHERE status NOT IN ('ARRIVED', 'DEPARTED')
       AND (status = 'CANCELLED' OR weather_score >= 1 OR dep_delay_min >= 30)) AS flights_at_risk,
  (SELECT count(*) FROM {connection_risk} WHERE risk_level = 'HIGH') AS connections_high,
  (SELECT count(DISTINCT passenger_id) FROM {connection_risk} WHERE risk_level = 'HIGH')
      AS passengers_to_rebook,
  (SELECT count(*) FROM {connection_risk} WHERE risk_level = 'MEDIUM') AS connections_medium
"""

TABLES = ("flight_state", "flight_impact", "connection_risk", "weather_latest")


@dataclass(frozen=True)
class S3Config:
    endpoint: str = "rustfs:9000"
    access_key: str = "fws-local-access"
    secret_key: str = "fws-local-secret-0001"
    use_ssl: bool = False
    url_style: str = "path"

    @classmethod
    def from_env(cls) -> S3Config:
        return cls(
            endpoint=os.environ.get("S3_ENDPOINT", cls.endpoint),
            access_key=os.environ.get("S3_ACCESS_KEY", cls.access_key),
            secret_key=os.environ.get("S3_SECRET_KEY", cls.secret_key),
            use_ssl=os.environ.get("S3_USE_SSL", "false").lower() == "true",
            url_style=os.environ.get("S3_URL_STYLE", cls.url_style),
        )


class TableNotReady(Exception):
    """The Iceberg metadata for a table does not exist yet (the Flink job has not committed)."""


def iceberg_scan_for(warehouse: str) -> Callable[[str], str]:
    return lambda table: f"iceberg_scan('{warehouse.rstrip('/')}/{table}')"


class Lake:
    def __init__(self, scan: Callable[[str], str], connection: duckdb.DuckDBPyConnection):
        self._scan = scan
        self._conn = connection
        self._lock = threading.Lock()  # one DuckDB connection, one query at a time

    @classmethod
    def open(cls, warehouse: str, s3: S3Config) -> Lake:
        conn = duckdb.connect(":memory:")
        for extension in ("httpfs", "iceberg"):
            try:
                conn.execute(f"LOAD {extension}")
            except duckdb.IOException:  # not installed yet; the Docker image installs at build time
                conn.execute(f"INSTALL {extension}")
                conn.execute(f"LOAD {extension}")
        conn.execute(
            "CREATE SECRET lake (TYPE S3, KEY_ID ?, SECRET ?, ENDPOINT ?, URL_STYLE ?, USE_SSL ?)",
            [s3.access_key, s3.secret_key, s3.endpoint, s3.url_style, s3.use_ssl],
        )
        return cls(iceberg_scan_for(warehouse), conn)

    def rows(self, template: str, **params: int) -> list[dict]:
        sql = template.format(**{t: self._scan(t) for t in TABLES}, **params)
        try:
            with self._lock:
                cur = self._conn.execute(sql)
                names = [d[0] for d in cur.description]
                return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
        except duckdb.IOException as exc:
            raise TableNotReady(str(exc).splitlines()[0]) from exc
