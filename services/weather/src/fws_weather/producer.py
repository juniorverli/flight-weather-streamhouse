"""Turn observations and forecasts into Kafka messages. Key {"iata": ...} on both topics:
weather.observations (one record per airport, latest METAR) and weather.forecasts (one record per
airport, latest TAF with all its periods)."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime
from typing import Protocol

from . import taf
from .metar import Observation
from .risk import classify

TOPIC = "weather.observations"
FORECAST_TOPIC = "weather.forecasts"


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


def to_forecast_message(forecast: taf.Forecast, source: str) -> tuple[dict, dict]:
    """(key, value) matching the Flink `forecast` table in sql/processing/00_sources.sql."""
    worst, codes = taf.classify(forecast)
    periods = []
    for p in forecast.periods:
        level, found = taf.classify_period(p)
        periods.append(
            {
                "valid_from": _iso(p.valid_from),
                "valid_to": _iso(p.valid_to),
                "change_type": p.change,
                "probability": p.probability,
                "visibility_m": p.visibility_m,
                "wind_kt": p.wind_kt,
                "gust_kt": p.gust_kt,
                "ceiling_ft": p.ceiling_ft,
                "wx": p.wx,
                "risk": level,
                "hazards": ",".join(found),
            }
        )
    key = {"iata": forecast.iata}
    value = {
        "iata": forecast.iata,
        "icao": forecast.icao,
        "issue_time": _iso(forecast.issue_time),
        "valid_from": _iso(forecast.valid_from),
        "valid_to": _iso(forecast.valid_to),
        "max_risk": worst,
        "max_hazards": ",".join(codes),
        "raw_taf": forecast.raw_taf,
        "source": source,
        "periods": periods,
    }
    return key, value


def publish_forecasts(
    producer: KafkaProducerLike,
    forecasts: list[taf.Forecast],
    source: str,
    topic: str = FORECAST_TOPIC,
) -> int:
    for forecast in forecasts:
        key, value = to_forecast_message(forecast, source)
        producer.produce(topic, json.dumps(key).encode(), json.dumps(value).encode())
    producer.flush(10)
    return len(forecasts)
