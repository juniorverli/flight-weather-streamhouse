"""Where observation records come from: the live API or a recorded file."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Iterator
from pathlib import Path

import httpx

from .stations import STATIONS

log = logging.getLogger("fws.weather")

API_URL = "https://aviationweather.gov/api/data/metar"
TAF_API_URL = "https://aviationweather.gov/api/data/taf"
# The API asks for a custom user agent and at most 100 requests per minute. We make one request
# per poll for all stations, and never more often than MIN_POLL_SECONDS.
USER_AGENT = "flight-weather-streamhouse/0.1 (demo; https://github.com/juniorverli/flight-weather-streamhouse)"
MIN_POLL_SECONDS = 60


class FetchError(RuntimeError):
    pass


class LiveSource:
    """One GET for all stations, a small on-disk cache, and conditional requests.

    Used for both endpoints: METARs (`API_URL`, the default) and TAFs (`TAF_API_URL`)."""

    def __init__(
        self,
        cache_path: Path | None = None,
        min_age_seconds: float = 300,
        client: httpx.Client | None = None,
        clock=time.time,
        api_url: str = API_URL,
    ):
        self.api_url = api_url
        self.cache_path = cache_path
        self.min_age = max(min_age_seconds, MIN_POLL_SECONDS)
        self.client = client or httpx.Client(timeout=15, headers={"User-Agent": USER_AGENT})
        self.clock = clock

    def _read_cache(self) -> dict | None:
        if not self.cache_path or not self.cache_path.exists():
            return None
        try:
            return json.loads(self.cache_path.read_text())
        except (OSError, json.JSONDecodeError):
            return None

    def _write_cache(self, entry: dict) -> None:
        if not self.cache_path:
            return
        try:
            self.cache_path.parent.mkdir(parents=True, exist_ok=True)
            self.cache_path.write_text(json.dumps(entry))
        except OSError as exc:
            log.warning("could not write cache %s: %s", self.cache_path, exc)

    def fetch(self) -> list[dict]:
        cached = self._read_cache()
        now = self.clock()
        if cached and now - cached["fetched_at"] < self.min_age:
            log.info("using cached response (%.0fs old)", now - cached["fetched_at"])
            return cached["records"]

        headers = {"If-None-Match": cached["etag"]} if cached and cached.get("etag") else {}
        params = {"ids": ",".join(STATIONS.values()), "format": "json"}
        try:
            response = self.client.get(self.api_url, params=params, headers=headers)
        except httpx.HTTPError as exc:
            raise FetchError(f"request failed: {exc}") from exc

        if response.status_code == 304 and cached:
            cached["fetched_at"] = now
            self._write_cache(cached)
            return cached["records"]
        if response.status_code == 204:
            return []
        if response.status_code == 429:
            raise FetchError("rate limited (HTTP 429); backing off")
        if response.status_code != 200:
            raise FetchError(f"unexpected HTTP {response.status_code}")
        try:
            records = response.json()
        except ValueError as exc:
            raise FetchError("response was not JSON") from exc
        if not isinstance(records, list):
            raise FetchError(f"expected a JSON array, got {type(records).__name__}")
        self._write_cache(
            {"fetched_at": now, "etag": response.headers.get("etag"), "records": records}
        )
        return records


def load_frames(path: Path) -> list[list[dict]]:
    """A recording is either a JSON array (one frame) or JSON Lines (one array per line)."""
    text = path.read_text()
    if path.suffix == ".jsonl":
        frames = [json.loads(line) for line in text.splitlines() if line.strip()]
    else:
        loaded = json.loads(text)
        if not isinstance(loaded, list):
            raise ValueError(f"{path}: expected a JSON array, got {type(loaded).__name__}")
        frames = [loaded] if loaded and isinstance(loaded[0], dict) else loaded
    if not frames or not all(isinstance(f, list) for f in frames):
        raise ValueError(f"{path}: expected a JSON array of records or JSON Lines of arrays")
    return frames


class ReplaySource:
    """Cycles through the frames of a recording. Never touches the network."""

    def __init__(self, path: Path):
        self.frames = load_frames(path)
        self._frames_iter: Iterator[list[dict]] = self._cycle()

    def _cycle(self) -> Iterator[list[dict]]:
        while True:
            yield from self.frames

    def fetch(self) -> list[dict]:
        return next(self._frames_iter)
