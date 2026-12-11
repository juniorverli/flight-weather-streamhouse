import json
import re
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest
from streamhouse_weather.cli import new_observations, run_once
from streamhouse_weather.metar import parse_records
from streamhouse_weather.producer import TOPIC, publish, to_message
from streamhouse_weather.sources import (
    MIN_POLL_SECONDS,
    USER_AGENT,
    FetchError,
    LiveSource,
    ReplaySource,
    load_frames,
)

ROOT = Path(__file__).resolve().parents[3]


class FakeProducer:
    def __init__(self):
        self.messages = []

    def produce(self, topic, key, value):
        self.messages.append((topic, json.loads(key), json.loads(value)))

    def flush(self, timeout=0):
        return 0


def live_source(tmp_path, handler, **kwargs):
    client = httpx.Client(
        transport=httpx.MockTransport(handler), headers={"User-Agent": USER_AGENT}
    )
    return LiveSource(cache_path=tmp_path / "cache.json", client=client, **kwargs)


# ---- the Kafka message must match the Flink table -------------------------------------------


def flink_weather_columns() -> list[str]:
    sql = (ROOT / "sql/processing/00_sources_sinks.sql").read_text()
    body = re.search(r"CREATE TEMPORARY TABLE weather \((.*?)\) WITH", sql, re.S).group(1)
    return [
        line.split()[0] for line in body.splitlines()
        if line.strip() and not line.strip().startswith(("PRIMARY", "--"))
    ]  # fmt: skip


def test_message_fields_match_the_flink_weather_table(recorded):
    obs = parse_records(recorded)[0][0]
    key, value = to_message(obs, "live")
    assert list(value) == flink_weather_columns()
    assert key == {"iata": obs.iata}


def test_message_values(recorded):
    obs = next(o for o in parse_records(recorded)[0] if o.iata == "FRA")
    _, value = to_message(obs, "replay")
    assert value["obs_time"] == "2026-12-11T15:20:00Z"
    assert value["weather_risk"] == "NONE" and value["hazards"] == ""
    assert value["source"] == "replay"


# ---- replay -----------------------------------------------------------------------------------


def test_replay_cycles_through_frames_forever(scenario_path):
    source = ReplaySource(scenario_path)
    frames = [source.fetch() for _ in range(len(source.frames) * 2)]
    assert frames[: len(source.frames)] == frames[len(source.frames) :]


def test_load_frames_accepts_a_single_json_array(tmp_path, recorded):
    path = tmp_path / "one.json"
    path.write_text(json.dumps(recorded))
    assert load_frames(path) == [recorded]


def test_load_frames_rejects_other_shapes(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text('{"a": 1}')
    with pytest.raises(ValueError):
        load_frames(path)


def test_replay_marks_messages_as_replay_and_retimes_them(scenario_path):
    producer, seen = FakeProducer(), {}
    before = datetime.now(UTC)
    sent = run_once(ReplaySource(scenario_path), producer, "replay", seen)
    assert sent == 8
    stamps = {m[2]["obs_time"] for m in producer.messages}
    assert all(m[0] == TOPIC and m[2]["source"] == "replay" for m in producer.messages)
    assert all(datetime.fromisoformat(s.replace("Z", "+00:00")) >= before.replace(microsecond=0)
               for s in stamps)  # fmt: skip


# ---- live -------------------------------------------------------------------------------------


def test_live_request_is_polite(tmp_path, recorded):
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["url"] = request.url
        seen["ua"] = request.headers["user-agent"]
        return httpx.Response(200, json=recorded, headers={"etag": 'W/"abc"'})

    records = live_source(tmp_path, handler).fetch()
    assert len(records) == 8
    assert seen["url"].path == "/api/data/metar"
    assert seen["url"].params["format"] == "json"
    assert set(seen["url"].params["ids"].split(",")) == {
        "EGLL", "EHAM", "EDDF", "LFPG", "LEMD", "LSZH", "EKCH", "LIRF"
    }  # fmt: skip
    assert "streamhouse-open" in seen["ua"]


def test_cache_prevents_a_second_request(tmp_path, recorded):
    calls = []
    clock = [1000.0]

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json=recorded)

    source = live_source(tmp_path, handler, min_age_seconds=300, clock=lambda: clock[0])
    source.fetch()
    clock[0] += 120
    assert source.fetch() == recorded
    assert len(calls) == 1
    clock[0] += 400
    source.fetch()
    assert len(calls) == 2


def test_not_modified_reuses_the_cache_and_sends_the_etag(tmp_path, recorded):
    clock = [1000.0]
    sent_etags = []

    def handler(request):
        sent_etags.append(request.headers.get("if-none-match"))
        if request.headers.get("if-none-match"):
            return httpx.Response(304)
        return httpx.Response(200, json=recorded, headers={"etag": '"v1"'})

    source = live_source(tmp_path, handler, min_age_seconds=60, clock=lambda: clock[0])
    source.fetch()
    clock[0] += 120
    assert source.fetch() == recorded
    assert sent_etags == [None, '"v1"']


def test_minimum_poll_interval_is_enforced(tmp_path):
    source = live_source(tmp_path, lambda r: httpx.Response(200, json=[]), min_age_seconds=1)
    assert source.min_age == MIN_POLL_SECONDS


@pytest.mark.parametrize("status", [429, 500, 503])
def test_errors_surface_as_fetch_error(tmp_path, status):
    source = live_source(tmp_path, lambda r: httpx.Response(status))
    with pytest.raises(FetchError):
        source.fetch()


def test_no_content_means_no_records(tmp_path):
    assert live_source(tmp_path, lambda r: httpx.Response(204)).fetch() == []


def test_garbage_body_is_a_fetch_error(tmp_path):
    with pytest.raises(FetchError):
        live_source(tmp_path, lambda r: httpx.Response(200, text="<html>")).fetch()
    with pytest.raises(FetchError):
        live_source(tmp_path / "b", lambda r: httpx.Response(200, json={"a": 1})).fetch()


def test_live_mode_publishes_only_new_observations(recorded):
    class Static:
        def fetch(self):
            return recorded

    producer, seen = FakeProducer(), {}
    assert run_once(Static(), producer, "live", seen) == 8
    assert run_once(Static(), producer, "live", seen) == 0
    assert len(producer.messages) == 8
    changed = [
        dict(r, obsTime=r["obsTime"] + 1800) if r["icaoId"] == "EGLL" else r for r in recorded
    ]

    class Changed:
        def fetch(self):
            return changed

    assert run_once(Changed(), producer, "live", seen) == 1
    assert producer.messages[-1][1] == {"iata": "LHR"}


def test_new_observations_tracks_per_station(recorded):
    observations = parse_records(recorded)[0]
    seen = {}
    assert len(new_observations(observations, seen)) == 8
    assert new_observations(observations, seen) == []


def test_publish_flushes(recorded):
    producer = FakeProducer()
    assert publish(producer, parse_records(recorded)[0], "live") == 8
