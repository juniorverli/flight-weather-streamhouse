"""Load profiles. One setting, `FWS_LOAD_PROFILE`, picks how the simulator behaves:

* `demo` (the default): today's behaviour, a few dozen flights and a few events per tick.
* `load`: a large rolling schedule and passenger base, generated deterministically from a seed,
  and a configurable target rate of changes per second, written in batches (see `loadgen.py`).

Everything else is a knob of the `load` profile and is read from `FWS_LOAD_*` variables, so a
compose file or a shell can set them without code changes. Nothing here touches the database.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass

DEMO = "demo"
LOAD = "load"
PROFILES = (DEMO, LOAD)

DEFAULT_RAMP = (100, 500, 1000, 2000)


def profile_from_env(env: Mapping[str, str] | None = None) -> str:
    env = os.environ if env is None else env
    name = env.get("FWS_LOAD_PROFILE", DEMO).strip().lower() or DEMO
    if name not in PROFILES:
        raise ValueError(f"FWS_LOAD_PROFILE must be one of {PROFILES}, got {name!r}")
    return name


def parse_steps(text: str) -> tuple[int, ...]:
    """'100,500,1000' -> (100, 500, 1000). Steps must be positive and strictly increasing."""
    try:
        steps = tuple(int(part) for part in text.replace(" ", "").split(",") if part)
    except ValueError as exc:
        raise ValueError(f"ramp steps must be integers, got {text!r}") from exc
    if not steps:
        raise ValueError("ramp needs at least one step")
    if any(s <= 0 for s in steps) or list(steps) != sorted(set(steps)):
        raise ValueError(f"ramp steps must be positive and strictly increasing, got {steps}")
    return steps


@dataclass(frozen=True)
class LoadConfig:
    """Size of the world and how it is written. `rate` is the target for the open-ended
    `fws-sim run`; the load-test command takes its own ramp."""

    seed: int = 1
    rate: float = 500.0  # changes per second (flight updates, new flights, bookings)
    flights: int = 3000  # flights in the rolling schedule at any time
    horizon_hours: float = 12.0  # how far ahead the schedule reaches
    passengers: int = 30000  # size of the passenger base bookings are drawn from
    bookings: int = 60000  # bookings written by the initial seed
    batch_ms: int = 100  # one transaction per this much pacing
    max_batch: int = 2000  # never more changes than this in one transaction
    keep_minutes: int = 60  # arrived or cancelled flights and their bookings are pruned after this
    canaries: int = 60  # flights reserved for end-to-end lag probes
    sync_commit: bool = True  # False = `SET synchronous_commit = off` for the writer session
    storms: tuple[str, ...] = ()  # airports with a permanent SEVERE storm (to match a replay)

    def __post_init__(self) -> None:
        if self.rate <= 0:
            raise ValueError("rate must be positive")
        if self.flights < self.canaries + 10:
            raise ValueError("flights must be at least canaries + 10")
        if self.batch_ms <= 0 or self.max_batch <= 0:
            raise ValueError("batch_ms and max_batch must be positive")
        if self.passengers <= 0 or self.bookings < 0 or self.horizon_hours <= 0:
            raise ValueError("passengers, horizon_hours must be positive and bookings >= 0")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> LoadConfig:
        env = os.environ if env is None else env
        defaults = cls()

        def num(name: str, default, cast):
            raw = env.get(f"FWS_LOAD_{name}")
            return default if raw in (None, "") else cast(raw)

        storms = tuple(s.strip().upper() for s in env.get("FWS_LOAD_STORMS", "").split(",") if s.strip())
        return cls(
            seed=num("SEED", defaults.seed, int),
            rate=num("RATE", defaults.rate, float),
            flights=num("FLIGHTS", defaults.flights, int),
            horizon_hours=num("HORIZON_HOURS", defaults.horizon_hours, float),
            passengers=num("PASSENGERS", defaults.passengers, int),
            bookings=num("BOOKINGS", defaults.bookings, int),
            batch_ms=num("BATCH_MS", defaults.batch_ms, int),
            max_batch=num("MAX_BATCH", defaults.max_batch, int),
            keep_minutes=num("KEEP_MINUTES", defaults.keep_minutes, int),
            canaries=num("CANARIES", defaults.canaries, int),
            sync_commit=env.get("FWS_LOAD_SYNC_COMMIT", "on").strip().lower() not in ("off", "0", "false"),
            storms=storms,
        )
