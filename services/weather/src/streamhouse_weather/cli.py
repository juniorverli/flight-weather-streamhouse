"""`streamhouse-weather run --mode live|replay`."""

from __future__ import annotations

import argparse
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path

from .metar import Observation, parse_records
from .producer import TOPIC, publish, retime
from .sources import MIN_POLL_SECONDS, FetchError, LiveSource, ReplaySource

log = logging.getLogger("streamhouse.weather")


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


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="streamhouse-weather", description=__doc__)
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
        default=Path(os.environ.get("WEATHER_CACHE", "/tmp/streamhouse-metar-cache.json")),
    )
    parser.add_argument("--once", action="store_true", help="poll once and exit")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    if args.mode == "replay":
        if not args.file:
            parser.error("--mode replay needs --file (or WEATHER_REPLAY_FILE)")
        source = ReplaySource(args.file)
        interval = args.interval if args.interval is not None else 10.0
    else:
        interval = max(args.interval if args.interval is not None else 600.0, MIN_POLL_SECONDS)
        source = LiveSource(cache_path=args.cache, min_age_seconds=interval / 2)

    from confluent_kafka import Producer  # imported late so unit tests don't need librdkafka

    producer = Producer({"bootstrap.servers": args.bootstrap, "client.id": "streamhouse-weather"})
    adapter = _ProducerAdapter(producer)
    last_seen: dict[str, datetime] = {}
    log.info("weather poller: mode=%s interval=%.0fs topic=%s", args.mode, interval, TOPIC)
    backoff = interval
    while True:
        try:
            sent = run_once(source, adapter, args.mode, last_seen)
            log.info("published %d observations", sent)
            backoff = interval
        except FetchError as exc:
            backoff = min(backoff * 2, 3600)
            log.warning("fetch failed: %s (next try in %.0fs)", exc, backoff)
        if args.once:
            return
        time.sleep(backoff)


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
