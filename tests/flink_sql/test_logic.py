"""Runs sql/processing/10_views.sql, the same file production uses, over fixture rows in Flink
batch mode and checks the results. Slow (starts a Flink container, ~30 s), so everything is one run.
"""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest

from tests.conftest import ROOT
from tests.flink_sql.runner import parse_tables, run_script

pytestmark = pytest.mark.flink

T0 = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)
FLIGHT_MIN = 100


@dataclass
class Case:
    name: str
    level: str
    reasons: str
    conn: int  # scheduled connection, minutes
    airports: tuple[str, str, str] = (
        "CLR",
        "CLR",
        "CLR",
    )  # inbound origin, connection, outbound dest
    in_delay: int = 0
    out_delay: int = 0
    in_status: str = "SCHEDULED"
    out_status: str = "SCHEDULED"
    expected: int | None = None  # expected connection minutes, default conn + out_delay - in_delay
    extra_bookings: int = 0


CASES = [
    Case("ok_clear", "LOW", "", 90),
    Case("tight_60", "MEDIUM", "TIGHT_CONNECTION", 60),
    Case("below_mct_40", "HIGH", "BELOW_MIN_CONNECT_TIME", 40, extra_bookings=2),
    Case("edge_45", "MEDIUM", "TIGHT_CONNECTION", 45),
    Case("edge_44", "HIGH", "BELOW_MIN_CONNECT_TIME", 44),
    Case("edge_75", "LOW", "", 75),
    Case("edge_74", "MEDIUM", "TIGHT_CONNECTION", 74),
    Case("delayed_inbound", "HIGH", "BELOW_MIN_CONNECT_TIME", 90, in_delay=50, in_status="DELAYED"),
    Case("missed", "HIGH", "CONNECTION_MISSED", 90, in_delay=120, in_status="DELAYED"),
    Case("outbound_also_late", "LOW", "", 60, out_delay=60, out_status="DELAYED"),
    Case("inbound_cancelled", "HIGH", "INBOUND_CANCELLED", 120, in_status="CANCELLED"),
    Case("outbound_cancelled", "HIGH", "OUTBOUND_CANCELLED", 120, out_status="CANCELLED"),
    Case(
        "outbound_departed",
        "CLOSED",
        "OUTBOUND_ALREADY_DEPARTED",
        120,
        in_status="ARRIVED",
        out_status="DEPARTED",
    ),
    Case("severe_origin_80", "HIGH", "SEVERE_WEATHER", 80, airports=("SVR", "CLR", "CLR")),
    Case("severe_origin_120", "MEDIUM", "SEVERE_WEATHER", 120, airports=("SVR", "CLR", "CLR")),
    Case("severe_at_connection", "MEDIUM", "SEVERE_WEATHER", 100, airports=("CLR", "SVR", "CLR")),
    Case("severe_final_dest", "HIGH", "SEVERE_WEATHER", 85, airports=("CLR", "CLR", "SVR")),
    Case(
        "severe_origin_but_departed",
        "LOW",
        "",
        90,
        airports=("SVR", "CLR", "CLR"),
        in_status="DEPARTED",
    ),
    Case("moderate_85", "MEDIUM", "MODERATE_WEATHER", 85, airports=("CLR", "CLR", "MOD")),
    Case("moderate_100", "LOW", "MODERATE_WEATHER", 100, airports=("CLR", "CLR", "MOD")),
    Case("unknown_station", "LOW", "", 90, airports=("UNK", "CLR", "UNK")),
    Case(
        "delay_plus_severe",
        "HIGH",
        "TIGHT_CONNECTION,SEVERE_WEATHER",
        90,
        airports=("CLR", "SVR", "CLR"),
        in_delay=20,
        in_status="DELAYED",
    ),
    Case(
        "cancelled_plus_severe",
        "HIGH",
        "OUTBOUND_CANCELLED,SEVERE_WEATHER",
        120,
        airports=("CLR", "SVR", "CLR"),
        out_status="CANCELLED",
    ),
]


def ts(dt: datetime) -> str:
    return f"TIMESTAMP '{dt:%Y-%m-%d %H:%M:%S}'"


def fixtures_sql() -> str:
    flights, bookings, segments = [], [], []
    for c in CASES:
        arr = T0 + timedelta(minutes=FLIGHT_MIN)
        dep_out = arr + timedelta(minutes=c.conn)
        legs = [
            (f"{c.name}-in", c.airports[0], c.airports[1], T0, arr, c.in_delay, c.in_status),
            (
                f"{c.name}-out",
                c.airports[1],
                c.airports[2],
                dep_out,
                dep_out + timedelta(minutes=FLIGHT_MIN),
                c.out_delay,
                c.out_status,
            ),
        ]
        for fid, o, d, dep, a, delay, status in legs:
            shift = timedelta(minutes=delay)
            flights.append(
                f"('{fid}', '{fid.upper()}', '{o}', '{d}', {ts(dep)}, {ts(a)}, "
                f"{ts(dep + shift)}, {ts(a + shift)}, '{status}', 'G1', {ts(T0)})"
            )
        for suffix in [""] + [f"_x{i}" for i in range(c.extra_bookings)]:
            bid = f"{c.name}{suffix}"
            bookings.append(f"('{bid}', 'P-{bid}', 'Pax {bid}', 'NONE', {ts(T0)})")
            segments.append(f"('{bid}', 1, '{c.name}-in')")
            segments.append(f"('{bid}', 2, '{c.name}-out')")
    bookings.append(f"('solo', 'P-solo', 'Pax solo', 'GOLD', {ts(T0)})")
    segments.append("('solo', 1, 'ok_clear-out')")  # a seat without a connection

    def view(name, columns, rows, casts=()):
        select = ", ".join(
            f"CAST({c} AS TIMESTAMP_LTZ(3)) AS {c}" if c in casts else c for c in columns
        )
        return (
            f"CREATE TEMPORARY VIEW {name} AS SELECT {select} FROM (VALUES\n  "
            + ",\n  ".join(rows)
            + f"\n) AS t({', '.join(columns)});\n"
        )

    return (
        "SET 'execution.runtime-mode' = 'batch';\n"
        "SET 'table.local-time-zone' = 'UTC';\n"
        "SET 'sql-client.execution.result-mode' = 'tableau';\n"
        "SET 'table.display.max-column-width' = '200';\n"
        + view(
            "flights",
            [
                "flight_id",
                "flight_no",
                "origin",
                "destination",
                "sched_dep",
                "sched_arr",
                "est_dep",
                "est_arr",
                "status",
                "gate",
                "updated_at",
            ],
            flights,
            casts={"sched_dep", "sched_arr", "est_dep", "est_arr", "updated_at"},
        )
        + view(
            "bookings",
            ["booking_id", "passenger_id", "passenger_name", "loyalty_tier", "created_at"],
            bookings,
            casts={"created_at"},
        )
        + view("booking_segments", ["booking_id", "segment_no", "flight_id"], segments)
        + view(
            "weather",
            ["iata", "weather_risk", "hazards"],
            [
                "('SVR', 'SEVERE', 'THUNDERSTORM')",
                "('MOD', 'MODERATE', 'STRONG_WIND')",
                "('CLR', 'NONE', '')",
            ],
        )
    )


QUERIES = """
SELECT connection_id, risk_level, risk_reasons, expected_connection_min,
       scheduled_connection_min, weather_score FROM connection_risk_v ORDER BY connection_id;
SELECT flight_id, status, dep_delay_min, origin_wx_risk, dest_wx_risk, weather_score
       FROM flight_state_v ORDER BY flight_id;
SELECT flight_id, pax_booked, connections_high, connections_medium
       FROM flight_impact_v ORDER BY flight_id;
"""


@pytest.fixture(scope="module")
def result():
    views = (ROOT / "sql/processing/10_views.sql").read_text()
    out = run_script(fixtures_sql() + views + QUERIES)
    tables = [
        t
        for t in parse_tables(out)
        if t
        and "connection_id" in t[0]
        or t
        and "dep_delay_min" in t[0]
        or t
        and "pax_booked" in t[0]
    ]
    assert len(tables) == 3, out[-3000:]
    connections, flights, impact = tables
    return {
        "connections": {r["connection_id"]: r for r in connections},
        "flights": {r["flight_id"]: r for r in flights},
        "impact": {r["flight_id"]: r for r in impact},
    }


@pytest.mark.parametrize("case", CASES, ids=lambda c: c.name)
def test_connection_risk(result, case):
    row = result["connections"][f"{case.name}-1"]
    assert (row["risk_level"], row["risk_reasons"]) == (case.level, case.reasons)
    expected = (
        case.expected if case.expected is not None else case.conn + case.out_delay - case.in_delay
    )
    assert int(row["expected_connection_min"]) == expected
    assert int(row["scheduled_connection_min"]) == case.conn


def test_one_row_per_booking_connection(result):
    expected = sum(1 + c.extra_bookings for c in CASES)
    assert len(result["connections"]) == expected  # 'solo' has one segment, so no connection


def test_flight_state_delay_and_weather(result):
    f = result["flights"]
    assert int(f["delayed_inbound-in"]["dep_delay_min"]) == 50
    assert f["delayed_inbound-in"]["status"] == "DELAYED"
    assert int(f["ok_clear-in"]["dep_delay_min"]) == 0
    assert (
        f["severe_origin_80-in"]["origin_wx_risk"],
        f["severe_origin_80-in"]["weather_score"],
    ) == ("SEVERE", "2")
    # Origin weather stops mattering once the flight has left, but is still reported.
    assert f["severe_origin_but_departed-in"]["origin_wx_risk"] == "SEVERE"
    assert f["severe_origin_but_departed-in"]["weather_score"] == "0"
    assert f["unknown_station-in"]["origin_wx_risk"] == "UNKNOWN"
    assert f["unknown_station-in"]["weather_score"] == "0"
    assert f["moderate_85-out"]["dest_wx_risk"] == "MODERATE"
    assert f["moderate_85-out"]["weather_score"] == "1"
    assert (
        f["inbound_cancelled-in"]["weather_score"] == "0"
    )  # cancelled flights are not at weather risk
    assert f["outbound_departed-in"]["weather_score"] == "0"  # arrived


def test_every_flight_is_in_flight_state_and_impact(result):
    assert len(result["flights"]) == 2 * len(CASES)
    assert set(result["impact"]) == set(result["flights"])


def test_flight_impact_counts(result):
    impact = result["impact"]
    below = impact["below_mct_40-in"]
    assert (below["pax_booked"], below["connections_high"], below["connections_medium"]) == (
        "3",
        "3",
        "0",
    )
    assert impact["below_mct_40-out"]["connections_high"] == "3"  # both legs of a connection count
    assert impact["ok_clear-out"]["pax_booked"] == "2"  # one connecting passenger + 'solo'
    assert (
        impact["tight_60-in"]["connections_high"],
        impact["tight_60-in"]["connections_medium"],
    ) == ("0", "1")
    assert impact["severe_origin_80-in"]["connections_high"] == "1"
    assert impact["outbound_departed-in"]["connections_high"] == "0"  # CLOSED is neither
