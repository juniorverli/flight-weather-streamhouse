"""Runs the dashboard's real SQL on DuckDB, over local Parquet files standing in for the Iceberg
tables (same columns, same types), and exercises the HTTP endpoints."""

import duckdb
import pytest
from fastapi.testclient import TestClient
from fws_dashboard.app import create_app
from fws_dashboard.lake import Lake, TableNotReady, iceberg_scan_for

TS = "TIMESTAMPTZ"


def make_tables(tmp_path):
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute("""
        CREATE TABLE flight_state AS SELECT * FROM (VALUES
          ('F1','SH1','LHR','FRA','SCHEDULED','A1', TIMESTAMPTZ '2026-12-11 10:00:00+00', TIMESTAMPTZ '2026-12-11 10:00:00+00', 0,  'NONE','', 'SEVERE','THUNDERSTORM', 2, 'NONE','','SEVERE','THUNDERSTORM', 2),
          ('F2','SH2','FRA','AMS','DELAYED',  'B2', TIMESTAMPTZ '2026-12-11 10:30:00+00', TIMESTAMPTZ '2026-12-11 11:30:00+00', 60, 'NONE','', 'NONE','',             0, 'NONE','','NONE','', 0),
          ('F3','SH3','AMS','CDG','SCHEDULED','C3', TIMESTAMPTZ '2026-12-11 11:00:00+00', TIMESTAMPTZ '2026-12-11 11:00:00+00', 0,  'NONE','', 'NONE','',             0, 'NONE','','NONE','', 0),
          ('F4','SH4','CDG','MAD','CANCELLED','D4', TIMESTAMPTZ '2026-12-11 12:00:00+00', TIMESTAMPTZ '2026-12-11 12:00:00+00', 0,  'NONE','', 'NONE','',             0, 'NONE','','NONE','', 0),
          ('F5','SH5','MAD','ZRH','DEPARTED', 'E5', TIMESTAMPTZ '2026-12-11 09:00:00+00', TIMESTAMPTZ '2026-12-11 09:00:00+00', 0,  'SEVERE','FOG','SEVERE','FOG',    2, 'NONE','','NONE','', 0),
          ('F6','SH6','ZRH','CPH','SCHEDULED','F6', TIMESTAMPTZ '2026-12-11 13:00:00+00', TIMESTAMPTZ '2026-12-11 13:00:00+00', 0,  'NONE','', 'NONE','',             0, 'MODERATE','STRONG_WIND','SEVERE','FOG', 2)
        ) t(flight_id, flight_no, origin, destination, status, gate, sched_dep, est_dep, dep_delay_min,
            origin_wx_risk, origin_hazards, dest_wx_risk, dest_hazards, weather_score,
            origin_fc_risk, origin_fc_hazards, dest_fc_risk, dest_fc_hazards, forecast_score)
    """)
    con.execute("""
        CREATE TABLE flight_impact AS SELECT * FROM (VALUES
          ('F1', 10, 3, 1), ('F2', 8, 0, 2), ('F3', 5, 1, 0), ('F4', 4, 2, 0)
        ) t(flight_id, pax_booked, connections_high, connections_medium)
    """)
    con.execute("""
        CREATE TABLE connection_risk AS SELECT * FROM (VALUES
          ('c1','b1','p1','Ana Ardent','GOLD',  'FRA','F2','SH2','DELAYED',  'F1','SH1','SCHEDULED', 60, 20, 0, 0, 'HIGH',  'BELOW_MIN_CONNECT_TIME'),
          ('c2','b2','p2','Bo Brook',  'NONE',  'FRA','F2','SH2','DELAYED',  'F1','SH1','SCHEDULED', 60, 10, 0, 0, 'HIGH',  'BELOW_MIN_CONNECT_TIME'),
          ('c3','b3','p3','Cy Calder', 'SILVER','AMS','F3','SH3','SCHEDULED','F4','SH4','CANCELLED', 90, 90, 0, 0, 'HIGH',  'OUTBOUND_CANCELLED'),
          ('c4','b3','p3','Cy Calder', 'SILVER','MAD','F4','SH4','CANCELLED','F5','SH5','DEPARTED',  90, 90, 0, 0, 'CLOSED','OUTBOUND_ALREADY_DEPARTED'),
          ('c5','b5','p5','Di Dane',   'NONE',  'CDG','F3','SH3','SCHEDULED','F6','SH6','SCHEDULED', 80, 80, 0, 0, 'MEDIUM','TIGHT_CONNECTION')
        ) t(connection_id, booking_id, passenger_id, passenger_name, loyalty_tier, connection_airport,
            inbound_flight_id, inbound_flight_no, inbound_status, outbound_flight_id, outbound_flight_no,
            outbound_status, scheduled_connection_min, expected_connection_min, weather_score, forecast_score,
            risk_level, risk_reasons)
    """)
    con.execute("""
        CREATE TABLE weather_latest AS SELECT * FROM (VALUES
          ('AMS','EHAM', TIMESTAMPTZ '2026-12-11 09:50:00+00', 'NONE',    '',            9999, 8,  NULL, NULL, 'VFR',  'live'),
          ('FRA','EDDF', TIMESTAMPTZ '2026-12-11 09:50:00+00', 'SEVERE',  'THUNDERSTORM', 3200, 20, 34,   1200, 'IFR',  'replay'),
          ('LHR','EGLL', TIMESTAMPTZ '2026-12-11 09:50:00+00', 'MODERATE','STRONG_WIND',  9999, 26, 33,   NULL, 'VFR',  'live')
        ) t(iata, icao, obs_time, weather_risk, hazards, visibility_m, wind_kt, gust_kt, ceiling_ft,
            flight_category, source)
    """)
    con.execute("""
        CREATE TABLE forecast_latest AS SELECT * FROM (VALUES
          ('FRA','EDDF', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-12 08:00:00+00', 'SEVERE',   'THUNDERSTORM', 'replay'),
          ('AMS','EHAM', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-12 08:00:00+00', 'NONE',     '',             'live'),
          ('LHR','EGLL', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-11 08:00:00+00', TIMESTAMPTZ '2026-12-12 08:00:00+00', 'MODERATE', 'HEAVY_RAIN',   'live')
        ) t(iata, icao, issue_time, valid_from, valid_to, max_risk, max_hazards, source)
    """)
    for name in ("flight_state", "flight_impact", "connection_risk", "weather_latest", "forecast_latest"):
        con.execute(f"COPY {name} TO '{tmp_path}/{name}.parquet' (FORMAT parquet)")
    return Lake(lambda t: f"read_parquet('{tmp_path}/{t}.parquet')", duckdb.connect())


@pytest.fixture
def client(tmp_path):
    return TestClient(create_app(make_tables(tmp_path)))


def test_flights_at_risk_selects_and_orders_correctly(client):
    body = client.get("/api/flights-at-risk").json()
    assert body["ready"] is True
    flights = [r["flight_no"] for r in body["rows"]]
    # SH5 has departed. Most HIGH connections first; SH6 is listed for its SEVERE forecast,
    # and ahead of the merely delayed SH2.
    assert flights == ["SH1", "SH4", "SH3", "SH6", "SH2"]
    first = body["rows"][0]
    assert first["connections_high"] == 3 and first["pax_booked"] == 10
    assert first["dest_hazards"] == "THUNDERSTORM"
    assert first["est_dep"].startswith("2026-12-11T10:00:00")  # timestamps are serialised


def test_flights_without_impact_rows_still_appear_with_zero_counts(client):
    rows = {r["flight_no"]: r for r in client.get("/api/flights-at-risk").json()["rows"]}
    assert rows["SH2"]["connections_high"] == 0 and rows["SH2"]["pax_booked"] == 8
    assert rows["SH2"]["dep_delay_min"] == 60


def test_passengers_to_rebook_lists_only_high_risk_gold_first(client):
    rows = client.get("/api/passengers-to-rebook").json()["rows"]
    assert [r["passenger_name"] for r in rows] == ["Ana Ardent", "Cy Calder", "Bo Brook"]
    assert all(r["risk_reasons"] for r in rows)


def test_limit_is_applied_and_validated(client):
    assert len(client.get("/api/passengers-to-rebook?limit=1").json()["rows"]) == 1
    assert client.get("/api/passengers-to-rebook?limit=0").status_code == 422
    assert client.get("/api/flights-at-risk?limit=100000").status_code == 422
    assert client.get("/api/flights-at-risk?limit=1;drop table x").status_code == 422


def test_summary_counts(client):
    # open = not departed/arrived: SH1, SH2, SH3, SH4 (cancelled), SH6
    # at risk = open and (cancelled, weather, SEVERE forecast, or 30+ min late): SH1, SH2, SH4, SH6
    assert client.get("/api/summary").json() == {
        "ready": True,
        "open_flights": 5,
        "flights_at_risk": 4,
        "connections_high": 3,
        "passengers_to_rebook": 3,
        "connections_medium": 1,
    }


def test_weather_worst_first(client):
    rows = client.get("/api/weather").json()["rows"]
    assert [r["iata"] for r in rows] == ["FRA", "LHR", "AMS"]
    assert rows[0]["gust_kt"] == 34 and rows[2]["gust_kt"] is None


def test_page_and_health(client):
    assert client.get("/healthz").json() == {"status": "ok"}
    page = client.get("/")
    assert page.status_code == 200 and "Passengers to rebook" in page.text


def test_missing_tables_give_an_empty_not_ready_answer(tmp_path):
    lake = Lake(lambda t: f"read_parquet('{tmp_path}/missing/{t}.parquet')", duckdb.connect())
    body = TestClient(create_app(lake)).get("/api/flights-at-risk").json()
    assert body["ready"] is False and body["rows"] == []
    with pytest.raises(TableNotReady):
        lake.rows("SELECT * FROM {flight_state}")


def test_iceberg_scan_expression():
    scan = iceberg_scan_for("s3://warehouse/paimon/streamhouse.db/")
    assert (
        scan("flight_state") == "iceberg_scan('s3://warehouse/paimon/streamhouse.db/flight_state')"
    )


def test_forecast_worst_first_and_forecast_columns_on_flights(client):
    rows = client.get("/api/forecast").json()["rows"]
    assert [(r["iata"], r["max_risk"]) for r in rows] == [
        ("FRA", "SEVERE"), ("LHR", "MODERATE"), ("AMS", "NONE")
    ]
    assert rows[0]["valid_to"].startswith("2026-12-12T08:00:00")
    flights = {r["flight_no"]: r for r in client.get("/api/flights-at-risk").json()["rows"]}
    assert flights["SH6"]["forecast_score"] == 2
    assert (flights["SH6"]["origin_fc_risk"], flights["SH6"]["dest_fc_hazards"]) == ("MODERATE", "FOG")
