"""`fws-weather --mode live|replay`: METARs (observations) and TAFs (forecasts) into Kafka."""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from . import taf
from .metar import Observation, parse_records
from .producer import FORECAST_TOPIC, TOPIC, publish, publish_forecasts, retime
from .sources import MIN_POLL_SECONDS, TAF_API_URL, FetchError, LiveSource, ReplaySource

MIN_FORECAST_POLL_SECONDS = 600  # TAFs are issued every 3 to 6 hours; no need to ask more often

log = logging.getLogger("fws.weather")


def new_observations(
    observations: list[Observation], last_seen: dict[str, datetime]
) -> list[Observation]:
    """Drop observations we already published, so a poll that returns nothing new produces nothing."""
    fresh = []
    for obs in observations:
        if last_seen.get(obs.iata) != obs.obs_time:
            fresh.append(obs)
            last_seen[obs.iata] = obs.obs_time
    return fresh


def run_once(source, producer, mode: str, last_seen: dict[str, datetime]) -> int:
    records = source.fetch()
    observations, problems = parse_records(records)
    for problem in problems:
        log.warning("skipped record: %s", problem)
    if mode == "replay":
        now = datetime.now(UTC)
        observations = [retime(o, now) for o in observations]  # every frame counts as new
    else:
        observations = new_observations(observations, last_seen)
    if not observations:
        return 0
    return publish(producer, observations, source=mode)


def new_forecasts(forecasts: list[taf.Forecast], last_seen: dict[str, datetime]) -> list[taf.Forecast]:
    """Drop forecasts we already published (same airport, same issue time)."""
    fresh = []
    for forecast in forecasts:
        if last_seen.get(forecast.iata) != forecast.issue_time:
            fresh.append(forecast)
            last_seen[forecast.iata] = forecast.issue_time
    return fresh


def run_forecast_once(source, producer, mode: str, last_seen: dict[str, datetime]) -> int:
    records = source.fetch()
    forecasts, problems = taf.parse_records(records)
    for problem in problems:
        log.warning("skipped TAF record: %s", problem)
    if mode == "replay":
        now = datetime.now(UTC)
        forecasts = [taf.retime(f, now) for f in forecasts]  # every frame counts as just issued
    else:
        forecasts = new_forecasts(forecasts, last_seen)
    if not forecasts:
        return 0
    return publish_forecasts(producer, forecasts, source=mode)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="fws-weather", description=__doc__)
    parser.add_argument(
        "--mode", choices=("live", "replay"), default=os.environ.get("WEATHER_MODE", "live")
    )
    parser.add_argument(
        "--file",
        type=Path,
        default=Path(os.environ["WEATHER_REPLAY_FILE"])
        if "WEATHER_REPLAY_FILE" in os.environ
        else None,
        help="recording to replay (JSON array or JSON Lines of arrays)",
    )
    parser.add_argument(
        "--forecast-file",
        type=Path,
        default=Path(os.environ["WEATHER_FORECAST_REPLAY_FILE"])
        if "WEATHER_FORECAST_REPLAY_FILE" in os.environ
        else None,
        help="TAF recording to replay (JSON array); replay mode publishes no forecasts without it",
    )
    parser.add_argument(
        "--forecasts",
        choices=("on", "off"),
        default=os.environ.get("WEATHER_FORECASTS", "on"),
        help="also poll TAF forecasts (live: every 30 min by default; replay: every 30 s)",
    )
    parser.add_argument(
        "--forecast-interval",
        type=float,
        default=float(os.environ["WEATHER_FORECAST_INTERVAL"])
        if "WEATHER_FORECAST_INTERVAL" in os.environ
        else None,
        help="seconds between TAF polls (live: min 600, default 1800; replay: default 30)",
    )
    parser.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094"))
    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.environ["WEATHER_INTERVAL"]) if "WEATHER_INTERVAL" in os.environ else None,
        help="seconds between polls (live: min 60, default 600; replay: default 10)",
    )
    parser.add_argument(
        "--cache",
        type=Path,
        default=Path(os.environ.get("WEATHER_CACHE", "/tmp/fws-metar-cache.json")),
        help="METAR cache file; the TAF cache sits next to it with '-taf' added to the name",
    )
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    forecast_source = None
    if args.mode == "replay":
        if not args.file:
            parser.error("--mode replay needs --file (or WEATHER_REPLAY_FILE)")
        source = ReplaySource(args.file)
        interval = args.interval if args.interval is not None else 10.0
        forecast_interval = args.forecast_interval if args.forecast_interval is not None else 30.0
        if args.forecasts == "on" and args.forecast_file:
            forecast_source = ReplaySource(args.forecast_file)
    else:
        interval = max(args.interval if args.interval is not None else 600.0, MIN_POLL_SECONDS)
        source = LiveSource(cache_path=args.cache, min_age_seconds=interval / 2)
        forecast_interval = max(
            args.forecast_interval if args.forecast_interval is not None else 1800.0,
            MIN_FORECAST_POLL_SECONDS,
        )
        if args.forecasts == "on":
            forecast_source = LiveSource(
                cache_path=args.cache.with_name(f"{args.cache.stem}-taf{args.cache.suffix}"),
                min_age_seconds=forecast_interval / 2,
                api_url=TAF_API_URL,
            )

    from confluent_kafka import Producer  # imported late so unit tests don't need librdkafka

    producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "fws-weather"})
    adapter = _ProducerAdapter(producer)
    last_seen: dict[str, datetime] = {}
    last_forecast_seen: dict[str, datetime] = {}
    log.info(
        "weather poller: mode=%s interval=%.0fs topic=%s forecasts=%s",
        args.mode,
        interval,
        TOPIC,
        f"every {forecast_interval:.0f}s -> {FORECAST_TOPIC}" if forecast_source else "off",
    )
    backoff, forecast_backoff = interval, forecast_interval
    next_metar = next_taf = 0.0
    while True:
        now = time.monotonic()
        if now >= next_metar:
            try:
                sent = run_once(source, adapter, args.mode, last_seen)
                log.info("published %d observations", sent)
                backoff = interval
            except FetchError as exc:
                backoff = min(backoff * 2, 3600)
                log.warning("fetch failed: %s (next try in %.0fs)", exc, backoff)
            next_metar = now + backoff
        if forecast_source is not None and now >= next_taf:
            try:  # a failing forecast feed must never stop the observations
                sent = run_forecast_once(forecast_source, adapter, args.mode, last_forecast_seen)
                log.info("published %d forecasts", sent)
                forecast_backoff = forecast_interval
            except FetchError as exc:
                forecast_backoff = min(forecast_backoff * 2, 7200)
                log.warning("TAF fetch failed: %s (next try in %.0fs)", exc, forecast_backoff)
            next_taf = now + forecast_backoff
        if args.once:
            return
        due = [next_metar] + ([next_taf] if forecast_source is not None else [])
        time.sleep(max(min(due) - time.monotonic(), 1.0))


class _ProducerAdapter:
    def __init__(self, producer):
        self._producer = producer

    def produce(self, topic: str, key: bytes, value: bytes) -> None:
        self._producer.produce(topic, key=key, value=value)
        self._producer.poll(0)

    def flush(self, timeout: float = 10) -> int:
        return self._producer.flush(timeout)


if __name__ == "__main__":
    main()
