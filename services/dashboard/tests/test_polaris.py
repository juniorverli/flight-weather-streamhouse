"""The Polaris metadata lookup and the sink-dependent table resolution, with a mocked catalog.
Nothing here talks to a real Polaris: this is the unverified path of the project (see STATUS.md)."""

import json

import duckdb
import httpx
import pytest
from fws_dashboard.lake import (
    Lake,
    LakeConfig,
    TableNotReady,
    polaris_scan_for,
)
from fws_dashboard.polaris import PolarisCatalog, PolarisConfig, PolarisError

BASE = "http://polaris:8181/api/catalog"


def catalog(handler, **config):
    cfg = PolarisConfig(catalog="fws_paimon", client_id="reader", client_secret="s3cret", **config)
    return PolarisCatalog(cfg, client=httpx.Client(transport=httpx.MockTransport(handler)))


def polaris_handler(calls, tables=("flight_state",), token_status=200):
    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path, request.headers.get("authorization")))
        if request.url.path.endswith("/v1/oauth/tokens"):
            assert request.method == "POST"
            if token_status != 200:
                return httpx.Response(token_status, json={"error": "invalid_client"})
            body = request.content.decode()
            assert "grant_type=client_credentials" in body and "PRINCIPAL_ROLE" in body
            assert request.headers["authorization"].startswith("Basic ")
            return httpx.Response(200, json={"access_token": "tok-1", "expires_in": 3600})
        assert request.method == "GET"  # read-only: nothing but GET after the token call
        assert request.headers["authorization"] == "Bearer tok-1"
        assert request.headers["polaris-realm"] == "POLARIS"
        name = request.url.path.rsplit("/", 1)[1]
        if name in tables:
            return httpx.Response(
                200, json={"metadata-location": f"s3://warehouse/x/{name}/metadata/v7.metadata.json"}
            )
        return httpx.Response(404, json={"error": {"code": 404}})

    return handler


def test_metadata_location_is_resolved_through_the_rest_catalog():
    calls = []
    cat = catalog(polaris_handler(calls))
    assert cat.metadata_location("flight_state") == (
        "s3://warehouse/x/flight_state/metadata/v7.metadata.json"
    )
    assert calls[1][1] == "/api/catalog/v1/fws_paimon/namespaces/streamhouse/tables/flight_state"


def test_the_token_is_reused_until_it_expires():
    calls = []
    cat = catalog(polaris_handler(calls))
    cat.metadata_location("flight_state")
    cat.metadata_location("flight_state")
    assert sum(path.endswith("/oauth/tokens") for _, path, _ in calls) == 1


def test_unknown_table_and_bad_credentials_are_polaris_errors():
    with pytest.raises(PolarisError, match="not in catalog"):
        catalog(polaris_handler([])).metadata_location("flight_impact")
    with pytest.raises(PolarisError, match="token request failed"):
        catalog(polaris_handler([], token_status=401)).metadata_location("flight_state")


def test_unreachable_polaris_is_a_polaris_error():
    def down(request):
        raise httpx.ConnectError("refused")

    with pytest.raises(PolarisError, match="unreachable"):
        catalog(down).metadata_location("flight_state")


def test_credentials_come_from_settings_or_the_bootstrap_file(tmp_path):
    f = tmp_path / "reader.json"
    f.write_text(json.dumps({"clientId": "id-from-file", "clientSecret": "secret-from-file"}))
    assert PolarisConfig(credentials_file=f).credentials() == ("id-from-file", "secret-from-file")
    assert PolarisConfig(client_id="a", client_secret="b", credentials_file=f).credentials() == (
        "a",
        "b",
    )
    with pytest.raises(PolarisError):
        PolarisConfig(credentials_file=tmp_path / "missing.json").credentials()


def test_lake_config_follows_fws_sink(monkeypatch):
    monkeypatch.delenv("FWS_SINK", raising=False)
    default = LakeConfig.from_env()
    assert default.sink == "paimon-table-location" and default.polaris_catalog is None
    monkeypatch.setenv("FWS_SINK", "paimon-polaris")
    assert LakeConfig.from_env().polaris_catalog == "fws_paimon"
    monkeypatch.setenv("FWS_SINK", "iceberg-polaris")
    assert LakeConfig.from_env().polaris_catalog == "fws_iceberg"
    monkeypatch.setenv("FWS_SINK", "nonsense")
    with pytest.raises(ValueError):
        LakeConfig.from_env()


def test_polaris_scan_expression():
    cat = catalog(polaris_handler([]))
    assert polaris_scan_for(cat)("flight_state") == (
        "iceberg_scan('s3://warehouse/x/flight_state/metadata/v7.metadata.json')"
    )


def test_only_the_tables_a_query_reads_are_looked_up(tmp_path):
    asked = []
    con = duckdb.connect()
    con.execute(f"COPY (SELECT 1 AS flight_id) TO '{tmp_path}/flight_state.parquet' (FORMAT parquet)")

    def scan(table):
        asked.append(table)
        return f"read_parquet('{tmp_path}/{table}.parquet')"

    lake = Lake(scan, duckdb.connect())
    assert lake.rows("SELECT flight_id FROM {flight_state}") == [{"flight_id": 1}]
    assert asked == ["flight_state"]


def test_a_polaris_failure_means_not_ready_not_a_crash():
    def broken(table):
        raise PolarisError("table streamhouse.flight_state is not in catalog fws_paimon yet")

    with pytest.raises(TableNotReady, match="not in catalog"):
        Lake(broken, duckdb.connect()).rows("SELECT * FROM {flight_state}")
