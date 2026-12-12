"""TAF parsing and classification, from a response recorded on 2026-12-12 around 09:30 UTC."""

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import pytest
from fws_weather import taf
from fws_weather.cli import new_forecasts, run_forecast_once
from fws_weather.metar import MetarError
from fws_weather.producer import FORECAST_TOPIC, publish_forecasts, to_forecast_message
from fws_weather.sources import TAF_API_URL, USER_AGENT, LiveSource, ReplaySource

ROOT = Path(__file__).resolve().parents[3]


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value):
        self.messages.append((topic, json.loads(key), json.loads(value)))

    def flush(self, timeout=0):
        return 0


def group(**changes):
    rec = {
        "timeFrom": 1797062400, "timeTo": 1797076800, "fcstChange": None, "probability": None,
        "wdir": 210, "wspd": 6, "wgst": None, "visib": "6+", "wxString": None, "clouds": [],
    }  # fmt: skip
    rec.update(changes)
    return rec


def record(*groups, icao="EDDF"):
    return {
        "icaoId": icao, "issueTime": "2026-12-12T08:25:00.000Z", "validTimeFrom": 1797062400,
        "validTimeTo": 1797163200, "rawTAF": f"TAF {icao} ...", "fcsts": list(groups),
    }  # fmt: skip


# ---- recorded response ------------------------------------------------------------------------


def test_all_recorded_stations_parse(recorded_taf):
    forecasts, problems = taf.parse_records(recorded_taf)
    assert problems == []
    assert {f.iata for f in forecasts} == {"LHR", "AMS", "FRA", "CDG", "MAD", "ZRH", "CPH", "FCO"}
    for f in forecasts:
        assert f.issue_time.tzinfo is not None and f.valid_from < f.valid_to
        assert f.periods and f.raw_taf.startswith("TAF")
        assert f.periods[0].change == "BASE"  # the first group is the prevailing forecast


def test_frankfurt_groups_and_change_types(recorded_taf):
    fra = next(f for f in taf.parse_records(recorded_taf)[0] if f.iata == "FRA")
    assert fra.issue_time == datetime(2026, 12, 12, 8, 25, tzinfo=UTC)
    assert [p.change for p in fra.periods] == ["BASE", "TEMPO", "TEMPO", "BECMG", "TEMPO", "TEMPO"]
    assert [p.probability for p in fra.periods] == [None, 30, None, None, None, 30]
    assert fra.periods[0].visibility_m == 9999  # "6+"
    assert fra.periods[0].ceiling_ft == 3000  # lowest BKN
    assert fra.periods[1].visibility_m is None  # '' in a change group: nothing stated
    assert fra.periods[1].wx == "SHRA"
    assert fra.periods[5].gust_kt == 25 and fra.periods[5].wind_kt == 15
    assert fra.periods[5].transient and not fra.periods[0].transient


def test_prob_group_without_tempo_is_transient(recorded_taf):
    lhr = next(f for f in taf.parse_records(recorded_taf)[0] if f.iata == "LHR")
    prob = [p for p in lhr.periods if p.change == "PROB"]
    assert prob and all(p.transient and p.probability in (30, 40) for p in prob)


def test_recorded_classification_is_pinned(recorded_taf):
    """Mostly transient (TEMPO/PROB) hazards on an ordinary December day, so nothing is SEVERE."""
    got = {f.iata: taf.classify(f) for f in taf.parse_records(recorded_taf)[0]}
    assert got == {
        "FRA": ("NONE", []),
        "LHR": ("MODERATE", ["LOW_CEILING", "HEAVY_RAIN"]),  # PROB40 TEMPO RA DZ ... , TEMPO +RA
        "AMS": ("MODERATE", ["LOW_CEILING"]),
        "CPH": ("NONE", []),
        "MAD": ("NONE", []),
        "CDG": ("MODERATE", ["LOW_CEILING", "LOW_VISIBILITY"]),
        "FCO": ("NONE", []),
        "ZRH": ("MODERATE", ["FOG", "SNOW"]),
    }


def test_bad_records_are_reported_not_fatal(recorded_taf):
    bad = [{"icaoId": "KJFK"}, {"icaoId": "EGLL"}, {"icaoId": "EDDF", "issueTime": "2026-01-01T00:00:00Z", "fcsts": []}]
    forecasts, problems = taf.parse_records(bad + recorded_taf[:1])
    assert len(forecasts) == 1 and len(problems) == 3
    with pytest.raises(MetarError):
        taf.parse_record({"icaoId": "KJFK"})


# ---- classification ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        (dict(wxString="TSRA", fcstChange="FM"), ("SEVERE", ["THUNDERSTORM"])),
        (dict(wxString="TSRA", fcstChange="BECMG"), ("SEVERE", ["THUNDERSTORM"])),
        (dict(wxString="TSRA", fcstChange="TEMPO"), ("MODERATE", ["THUNDERSTORM"])),  # capped
        (dict(wxString="TS", fcstChange=None, probability=40), ("MODERATE", ["THUNDERSTORM"])),
        (dict(visib=0.3, fcstChange="BECMG"), ("SEVERE", ["LOW_VISIBILITY"])),
        (dict(visib=0.3, fcstChange="TEMPO"), ("MODERATE", ["LOW_VISIBILITY"])),
        (dict(wspd=36), ("SEVERE", ["STRONG_WIND"])),
        (dict(wspd=20, wgst=31, fcstChange="TEMPO"), ("MODERATE", ["STRONG_GUSTS"])),
        (dict(visib="", wxString=None), ("NONE", [])),
        (dict(clouds=[{"cover": "OVC", "base": 150}], fcstChange="FM"), ("SEVERE", ["LOW_CEILING"])),
    ],
)
def test_period_classification(fields, expected):
    period = taf.parse_period(group(**fields))
    assert taf.classify_period(period) == expected


def test_forecast_worst_risk_collects_hazards_of_the_worst_periods_only():
    f = taf.parse_record(
        record(
            group(),
            group(fcstChange="TEMPO", wxString="FG"),  # capped MODERATE... and FG is MODERATE
            group(fcstChange="FM", wxString="TSRA"),
            group(fcstChange="BECMG", visib=0.3),
        )
    )
    assert taf.classify(f) == ("SEVERE", ["THUNDERSTORM", "LOW_VISIBILITY"])


def test_retime_shifts_everything_relative_to_the_issue_time(recorded_taf):
    f = taf.parse_records(recorded_taf)[0][0]
    now = datetime(2027, 1, 1, 12, 0, tzinfo=UTC)
    g = taf.retime(f, now)
    assert g.issue_time == now
    shift = now - f.issue_time
    assert g.valid_to == f.valid_to + shift
    assert [p.valid_from for p in g.periods] == [p.valid_from + shift for p in f.periods]
    assert taf.classify(g) == taf.classify(f)


# ---- Kafka message ----------------------------------------------------------------------------


def flink_forecast_columns() -> tuple[list[str], list[str]]:
    sql = (ROOT / "sql/processing/00_sources.sql").read_text()
    body = re.search(r"CREATE TEMPORARY TABLE forecast \((.*?)\) WITH", sql, re.S).group(1)
    top = re.sub(r"ARRAY<ROW<.*?>>", "ARRAY_PLACEHOLDER", body, flags=re.S)
    cols = [
        line.split()[0] for line in top.splitlines()
        if line.strip() and not line.strip().startswith(("PRIMARY", "--"))
    ]  # fmt: skip
    row = re.search(r"ARRAY<ROW<(.*?)>>", body, re.S).group(1)
    fields = [part.strip().split()[0] for part in row.split(",") if part.strip()]
    return cols, fields


def test_message_fields_match_the_flink_forecast_table(recorded_taf):
    forecast = taf.parse_records(recorded_taf)[0][0]
    key, value = to_forecast_message(forecast, "live")
    columns, period_fields = flink_forecast_columns()
    assert list(value) == columns
    assert all(list(p) == period_fields for p in value["periods"])
    assert key == {"iata": forecast.iata}
    assert len(value["periods"]) == len(forecast.periods)


def test_message_values(recorded_taf):
    fra = next(f for f in taf.parse_records(recorded_taf)[0] if f.iata == "FRA")
    _, value = to_forecast_message(fra, "replay")
    assert value["issue_time"] == "2026-12-12T08:25:00Z"
    assert value["valid_to"] == "2026-12-13T12:00:00Z"
    assert value["max_risk"] == "NONE" and value["max_hazards"] == ""
    assert value["source"] == "replay"
    assert value["periods"][1]["change_type"] == "TEMPO"
    assert value["periods"][1]["probability"] == 30 and value["periods"][1]["visibility_m"] is None


def test_scenario_forecasts_are_risky_at_the_right_time(taf_scenario_path):
    forecasts = taf.parse_records(json.loads(taf_scenario_path.read_text()))[0]
    by = {f.iata: f for f in forecasts}
    assert taf.classify(by["FRA"]) == ("SEVERE", ["THUNDERSTORM", "STRONG_GUSTS"])
    assert taf.classify(by["LHR"])[0] == "SEVERE"
    assert taf.classify(by["AMS"]) == ("MODERATE", ["STRONG_GUSTS", "STRONG_WIND"])  # TEMPO: capped
    assert taf.classify(by["CPH"]) == ("NONE", [])
    _, value = to_forecast_message(taf.retime(by["FRA"], datetime(2026, 12, 12, 10, 0, tzinfo=UTC)), "replay")
    severe = [p for p in value["periods"] if p["risk"] == "SEVERE"]
    assert [p["valid_from"] for p in severe] == ["2026-12-12T12:00:00Z"]  # issued 10:00, FM +2 h


# ---- polling ----------------------------------------------------------------------------------


def test_live_taf_request_uses_the_taf_endpoint(tmp_path, recorded_taf):
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = request.url
        return httpx.Response(200, json=recorded_taf)

    client = httpx.Client(transport=httpx.MockTransport(handler), headers={"User-Agent": USER_AGENT})
    source = LiveSource(cache_path=tmp_path / "taf.json", client=client, api_url=TAF_API_URL)
    assert len(source.fetch()) == 8
    assert seen["url"].path == "/api/data/taf" and seen["url"].params["format"] == "json"


def test_live_mode_publishes_only_new_forecasts(recorded_taf):
    class Static:
        def __init__(self, data):
            self.data = data

        def fetch(self):
            return self.data

    producer, seen = FakeProducer(), {}
    assert run_forecast_once(Static(recorded_taf), producer, "live", seen) == 8
    assert run_forecast_once(Static(recorded_taf), producer, "live", seen) == 0
    assert {m[0] for m in producer.messages} == {FORECAST_TOPIC}
    reissued = [
        dict(r, issueTime="2026-12-12T09:00:00.000Z") if r["icaoId"] == "EGLL" else r
        for r in recorded_taf
    ]
    assert run_forecast_once(Static(reissued), producer, "live", seen) == 1
    assert producer.messages[-1][1] == {"iata": "LHR"}


def test_new_forecasts_tracks_per_station(recorded_taf):
    forecasts = taf.parse_records(recorded_taf)[0]
    seen = {}
    assert len(new_forecasts(forecasts, seen)) == 8
    assert new_forecasts(forecasts, seen) == []


def test_replay_marks_forecasts_as_replay_and_retimes_them(taf_scenario_path):
    producer = FakeProducer()
    before = datetime.now(UTC) - timedelta(seconds=5)
    assert run_forecast_once(ReplaySource(taf_scenario_path), producer, "replay", {}) == 8
    values = [m[2] for m in producer.messages]
    assert {v["source"] for v in values} == {"replay"}
    for v in values:
        assert datetime.fromisoformat(v["issue_time"].replace("Z", "+00:00")) >= before


def test_publish_flushes(recorded_taf):
    producer = FakeProducer()
    assert publish_forecasts(producer, taf.parse_records(recorded_taf)[0], "live") == 8
