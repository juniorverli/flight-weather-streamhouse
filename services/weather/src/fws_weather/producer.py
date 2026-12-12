"""Turn observations into Kafka messages. Topic: weather.observations, key {"iata": ...}."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from typing import Protocol

from .metar import Observation
from .risk import classify

TOPIC = "weather.observations"


class KafkaProducerLike(Protocol):
    def produce(self, topic: str, key: bytes, value: bytes) -> None: ...
    def flush(self, timeout: float = ...) -> int: ...


def _iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def to_message(obs: Observation, source: str) -> tuple[dict, dict]:
    """(key, value) matching the Flink `weather` table in sql/processing/00_sources_sinks.sql."""
    risk, codes = classify(obs)
    key = {"iata": obs.iata}
    value = {
        "iata": obs.iata,
        "icao": obs.icao,
        "obs_time": _iso(obs.obs_time),
        "visibility_m": obs.visibility_m,
        "wind_kt": obs.wind_kt,
        "gust_kt": obs.gust_kt,
        "ceiling_ft": obs.ceiling_ft,
        "wx": obs.wx,
        "flight_category": obs.flight_category,
        "weather_risk": risk,
        "hazards": ",".join(codes),
        "raw_metar": obs.raw_metar,
        "source": source,
    }
    return key, value


def retime(obs: Observation, now: datetime) -> Observation:
    """For replay: pretend the recorded observation was just made."""
    return replace(obs, obs_time=now)


def publish(
    producer: KafkaProducerLike, observations: list[Observation], source: str, topic: str = TOPIC
) -> int:
    for obs in observations:
        key, value = to_message(obs, source)
        producer.produce(topic, json.dumps(key).encode(), json.dumps(value).encode())
    producer.flush(10)
    return len(observations)
