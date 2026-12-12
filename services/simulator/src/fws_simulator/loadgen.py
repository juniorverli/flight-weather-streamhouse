"""Deterministic generator for the `load` profile. Pure: it returns changes and never writes.

Given the same `LoadConfig` (seed included) and the same sequence of `tick(now, n)` calls it
produces the same changes, which is what makes a load run repeatable and testable.

What it generates, and why it is not uniform noise:

* **Hubs.** Airports have weights; busy hubs get more flights and more events.
* **Time of day.** Departures follow a daily intensity curve with morning and evening peaks.
* **Bad weather.** Per airport and day there are storm episodes (a start, a duration, a level).
  While an airport has one, delays there are several times more likely and several times longer,
  and cancellations become likely. The same airports can be pinned to a permanent storm with
  `LoadConfig.storms` so that the delays line up with the replay weather scenario. The storms
  are synthetic and generated from the seed; they do not read the weather topics.
* **Knock-on delays.** A long delay on an inbound flight often delays outbound flights from the
  same airport that leave soon after it lands.
* **Passengers.** Bookings draw from a fixed passenger base with a heavy tail (some passengers
  fly often), and their itineraries chain real flights of the schedule through a hub with a
  50 to 150 minute scheduled connection, as in the demo profile.

Every figure here is an assumption chosen to look plausible, not a measurement of any airline.
"""

from __future__ import annotations

import bisect
import heapq
import math
import random
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime, timedelta

from .events import derive_status
from .model import (
    ARRIVED,
    BOARDING_LEAD_MIN,
    CANCELLED,
    DELAYED,
    SCHEDULED,
    Booking,
    Change,
    Flight,
    NewBooking,
    NewFlight,
    UpdateFlight,
)
from .profiles import LoadConfig
from .schedule import (
    FIRST_NAMES,
    LAST_NAMES,
    MAX_SCHEDULED_CONNECTION_MIN,
    MIN_SCHEDULED_CONNECTION_MIN,
    block_minutes,
    random_gate,
)

# Relative size of each airport. Keys are the airports of the demo set.
HUB_WEIGHT: dict[str, float] = {
    "LHR": 1.0,
    "FRA": 0.95,
    "AMS": 0.9,
    "CDG": 0.9,
    "MAD": 0.6,
    "FCO": 0.5,
    "ZRH": 0.4,
    "CPH": 0.4,
}
AIRPORT_ORDER = tuple(HUB_WEIGHT)

# Departure intensity by UTC hour: a night trough, a morning peak and an evening peak.
HOURLY_INTENSITY = (
    0.10, 0.05, 0.05, 0.10, 0.30, 0.70, 1.00, 0.95, 0.80, 0.65, 0.60, 0.65,
    0.75, 0.70, 0.60, 0.65, 0.80, 0.95, 1.00, 0.85, 0.60, 0.40, 0.25, 0.15,
)  # fmt: skip

# Event mix once the time-driven status changes and new flights are accounted for.
EVENT_KINDS = ("delay", "recover", "gate_change", "new_booking", "cancellation")
EVENT_WEIGHTS = (40, 8, 14, 37, 1)

# Median extra delay in minutes by storm level at either end (0 none, 1 moderate, 2 severe).
DELAY_MEDIAN_MIN = (14.0, 45.0, 100.0)
DELAY_SIGMA = 0.6
MAX_INCREMENT_MIN = 240
# Chance that a cancellation event really cancels, by storm level (otherwise it becomes a delay).
CANCEL_ACCEPT = (0.02, 0.20, 0.50)
# Boost of the chance that a storm airport is picked for a delay, recovery or cancellation.
STORM_PICK_BOOST = (0.0, 6.0, 12.0)
KNOCK_ON_MIN_DELAY = 30
KNOCK_ON_PROBABILITY = 0.35
KNOCK_ON_WINDOW_MIN = 180

TIERS = ("NONE", "SILVER", "GOLD")
TIER_WEIGHTS = (70, 22, 8)


@dataclass(frozen=True)
class Storm:
    airport: str
    start: datetime
    end: datetime
    level: int  # 1 moderate, 2 severe


def storms_for_day(seed: int, day: date) -> list[Storm]:
    """Storm episodes that start on `day` (UTC). Deterministic in (seed, day)."""
    rng = random.Random(f"fws-storms:{seed}:{day.isoformat()}")
    midnight = datetime(day.year, day.month, day.day, tzinfo=UTC)
    out: list[Storm] = []
    for airport in AIRPORT_ORDER:
        count = rng.choices((0, 1, 2), weights=(70, 25, 5))[0]
        for _ in range(count):
            start = midnight + timedelta(minutes=rng.uniform(0, 24 * 60))
            hours = min(8.0, max(1.0, math.exp(rng.gauss(math.log(3.0), 0.4))))
            level = 2 if rng.random() < 0.35 else 1
            out.append(Storm(airport, start, start + timedelta(hours=hours), level))
    return out


def _round5(minutes: float) -> int:
    return max(5, int(round(minutes / 5.0)) * 5)


def _round5_dt(dt: datetime) -> datetime:
    dt = dt.replace(second=0, microsecond=0)
    return dt - timedelta(minutes=dt.minute % 5)


class LoadGenerator:
    def __init__(self, config: LoadConfig, now: datetime):
        self.cfg = config
        self.rng = random.Random(config.seed)
        self._storm_cache: dict[date, list[Storm]] = {}
        self.flights: dict[str, Flight] = {}
        self.canaries: list[str] = []
        self._canary_set: set[str] = set()
        self._canary_next = 0
        self._ground_origin: dict[str, list[str]] = {a: [] for a in AIRPORT_ORDER}
        self._ground_dest: dict[str, list[str]] = {a: [] for a in AIRPORT_ORDER}
        self._by_origin: dict[str, list[tuple[datetime, str]]] = {a: [] for a in AIRPORT_ORDER}
        self._wake: dict[str, datetime] = {}
        self._heap: list[tuple[datetime, int, str]] = []
        self._heap_seq = 0
        self._flight_number = 100
        self._canary_number = 1
        self._booking_serial = 1
        self._cursor = now  # schedule has been generated up to here
        self._carry = 0.0
        self._last_compact = now
        self.counts: dict[str, int] = {
            "new_flight": 0, "status": 0, "delay": 0, "recover": 0, "gate_change": 0,
            "new_booking": 0, "cancellation": 0, "knock_on": 0, "canary": 0,
        }  # fmt: skip

    # ---- weather episodes -------------------------------------------------------------------

    def storm_level(self, airport: str, now: datetime) -> int:
        if airport in self.cfg.storms:
            return 2
        level = 0
        for day in (now.date() - timedelta(days=1), now.date()):
            storms = self._storm_cache.get(day)
            if storms is None:
                storms = self._storm_cache[day] = storms_for_day(self.cfg.seed, day)
            for s in storms:
                if s.airport == airport and s.start <= now < s.end:
                    level = max(level, s.level)
        return level

    def _levels(self, now: datetime) -> dict[str, int]:
        return {a: self.storm_level(a, now) for a in AIRPORT_ORDER}

    # ---- schedule ---------------------------------------------------------------------------

    def _departure(self, start: datetime, end: datetime) -> datetime:
        span = (end - start).total_seconds()
        top = max(HOURLY_INTENSITY)
        for _ in range(50):
            dep = start + timedelta(seconds=self.rng.random() * span)
            if self.rng.random() < HOURLY_INTENSITY[dep.hour] / top:
                return dep
        return dep

    def _airport(self, exclude: str | None = None) -> str:
        names = [a for a in AIRPORT_ORDER if a != exclude]
        return self.rng.choices(names, weights=[HUB_WEIGHT[a] for a in names])[0]

    def _register(self, f: Flight, now: datetime, canary: bool = False) -> None:
        self.flights[f.flight_id] = f
        bisect.insort(self._by_origin[f.origin], (f.sched_dep, f.flight_id))
        if canary:
            self.canaries.append(f.flight_id)
            self._canary_set.add(f.flight_id)
        else:
            self._ground_origin[f.origin].append(f.flight_id)
            self._ground_dest[f.destination].append(f.flight_id)
        self._schedule_wake(f, now)

    def _make_flight(self, dep: datetime, *, canary: bool = False) -> Flight:
        origin = self._airport()
        destination = self._airport(exclude=origin)
        dep = _round5_dt(dep)
        arr = dep + timedelta(minutes=block_minutes(origin, destination, self.rng))
        if canary:
            flight_no = f"SHC{self._canary_number:03d}"
            self._canary_number += 1
        else:
            flight_no = f"SH{self._flight_number}"
            self._flight_number += 1
        return Flight(
            flight_id=f"{flight_no}-{dep:%Y%m%d}",
            flight_no=flight_no,
            origin=origin,
            destination=destination,
            sched_dep=dep,
            sched_arr=arr,
            est_dep=dep,
            est_arr=arr,
            status=SCHEDULED,
            gate=random_gate(self.rng),
        )

    @property
    def _flights_per_hour(self) -> float:
        return self.cfg.flights / (self.cfg.horizon_hours + 1.5)

    def initial_flights(self, now: datetime) -> list[NewFlight]:
        """The starting schedule: from 90 minutes ago to the horizon, plus the canary flights."""
        start = now - timedelta(minutes=90)
        end = now + timedelta(hours=self.cfg.horizon_hours)
        out: list[NewFlight] = []
        regular = self.cfg.flights - self.cfg.canaries
        for _ in range(regular):
            f = self._make_flight(self._departure(start, end))
            f = replace(f, status=derive_status(f, now))
            self._register(f, now)
            out.append(NewFlight(f))
        c_start = now + timedelta(hours=min(4.0, self.cfg.horizon_hours / 2))
        c_end = max(c_start + timedelta(hours=1), end - timedelta(hours=1))
        for _ in range(self.cfg.canaries):
            f = self._make_flight(self._departure(c_start, c_end), canary=True)
            self._register(f, now, canary=True)
            out.append(NewFlight(f))
        self.counts["new_flight"] += len(out)
        self._cursor = end
        return out

    def adopt(self, flights: list[Flight], next_booking_serial: int, now: datetime) -> None:
        """Take over flights that are already in the database (a restart of `fws-sim run`)."""
        for f in sorted(flights, key=lambda x: x.flight_id):
            canary = f.flight_no.startswith("SHC")
            if canary:
                self._canary_number = max(self._canary_number, int(f.flight_no[3:]) + 1)
            elif f.flight_no[2:].isdigit():
                self._flight_number = max(self._flight_number, int(f.flight_no[2:]) + 1)
            self._register(f, now, canary=canary)
            self._cursor = max(self._cursor, f.sched_dep)
        self._booking_serial = next_booking_serial
        self._last_compact = now

    # ---- passengers and bookings ------------------------------------------------------------

    def passenger(self, index: int) -> tuple[str, str, str]:
        """(passenger_id, name, loyalty tier) of passenger `index`, fixed by the seed."""
        r = random.Random(f"fws-passenger:{self.cfg.seed}:{index}")
        name = f"{r.choice(FIRST_NAMES)} {r.choice(LAST_NAMES)}"
        tier = r.choices(TIERS, weights=TIER_WEIGHTS)[0]
        return f"P{index + 1:07d}", name, tier

    def _passenger_index(self) -> int:
        # Squaring a uniform number piles probability on small indexes: a few frequent flyers.
        return min(self.cfg.passengers - 1, int(self.cfg.passengers * self.rng.random() ** 2))

    def _sellable(self, f: Flight, now: datetime) -> bool:
        return (
            f.status in (SCHEDULED, DELAYED)
            and f.est_dep > now + timedelta(minutes=60)
            and f.flight_id not in self._canary_set
        )

    def _onward(self, last: Flight, came_from: str, now: datetime) -> Flight | None:
        lo = last.sched_arr + timedelta(minutes=MIN_SCHEDULED_CONNECTION_MIN)
        hi = last.sched_arr + timedelta(minutes=MAX_SCHEDULED_CONNECTION_MIN)
        entries = self._by_origin[last.destination]
        i = bisect.bisect_left(entries, (lo, ""))
        options = []
        while i < len(entries) and entries[i][0] <= hi:
            f = self.flights.get(entries[i][1])
            if f and f.destination not in (came_from, last.destination) and self._sellable(f, now):
                options.append(f)
            i += 1
        return self.rng.choice(options) if options else None

    def make_booking(self, now: datetime, first: Flight | None = None) -> NewBooking | None:
        first = first or self._pick_ground(now, None, sellable=True, stormy=False)
        if first is None:
            return None
        legs = [first]
        for p_more in (0.6, 0.35):
            if self.rng.random() >= p_more:
                break
            nxt = self._onward(legs[-1], legs[-1].origin, now)
            if nxt is None:
                break
            legs.append(nxt)
        pid, name, tier = self.passenger(self._passenger_index())
        booking = Booking(
            booking_id=f"BK{self._booking_serial:09d}",
            passenger_id=pid,
            passenger_name=name,
            loyalty_tier=tier,
            flight_ids=[f.flight_id for f in legs],
        )
        self._booking_serial += 1
        return NewBooking(booking)

    def initial_bookings(self, now: datetime, chunk: int = 2000) -> Iterator[list[NewBooking]]:
        """`cfg.bookings` bookings, in chunks, drawn from the passenger base."""
        made = 0
        misses = 0
        while made < self.cfg.bookings and misses < 1000:
            batch: list[NewBooking] = []
            while len(batch) < chunk and made + len(batch) < self.cfg.bookings and misses < 1000:
                b = self.make_booking(now)
                if b is None:
                    misses += 1
                    continue
                batch.append(b)
            made += len(batch)
            self.counts["new_booking"] += len(batch)
            if batch:
                yield batch

    # ---- picking ----------------------------------------------------------------------------

    def _valid_ground(self, fid: str, now: datetime, sellable: bool) -> Flight | None:
        f = self.flights.get(fid)
        if f is None or f.status not in (SCHEDULED, DELAYED) or f.est_dep <= now:
            return None
        if fid in self._canary_set:
            return None
        if sellable and not self._sellable(f, now):
            return None
        return f

    def _pick_ground(
        self,
        now: datetime,
        levels: dict[str, int] | None,
        *,
        sellable: bool = False,
        stormy: bool = True,
    ) -> Flight | None:
        levels = levels if levels is not None else (self._levels(now) if stormy else {})
        weights = [
            HUB_WEIGHT[a] * (1.0 + (STORM_PICK_BOOST[levels.get(a, 0)] if stormy else 0.0))
            for a in AIRPORT_ORDER
        ]
        for _ in range(8):
            airport = self.rng.choices(AIRPORT_ORDER, weights=weights)[0]
            lists = self._ground_origin if self.rng.random() < 0.5 else self._ground_dest
            pool = lists[airport]
            if not pool:
                continue
            for _ in range(4):
                i = self.rng.randrange(len(pool))
                f = self._valid_ground(pool[i], now, sellable)
                if f is not None:
                    return f
                gone = self.flights.get(pool[i])
                if gone is None or gone.est_dep <= now or gone.status not in (SCHEDULED, DELAYED):
                    pool[i] = pool[-1]  # stale: drop it
                    pool.pop()
                    if not pool:
                        break
        return None

    # ---- status wake-ups --------------------------------------------------------------------

    def _next_wake(self, f: Flight, now: datetime) -> datetime | None:
        if f.status in (ARRIVED, CANCELLED):
            return None
        marks = (f.est_dep - timedelta(minutes=BOARDING_LEAD_MIN), f.est_dep, f.est_arr)
        later = [m for m in marks if m > now]
        return min(later) if later else None

    def _schedule_wake(self, f: Flight, now: datetime) -> None:
        nw = self._next_wake(f, now)
        if nw is None:
            return
        current = self._wake.get(f.flight_id)
        if current is None or nw < current:
            self._wake[f.flight_id] = nw
            self._heap_seq += 1
            heapq.heappush(self._heap, (nw, self._heap_seq, f.flight_id))

    def _due_status_changes(self, now: datetime, limit: int) -> list[tuple[str, dict]]:
        out: list[tuple[str, dict]] = []
        while self._heap and self._heap[0][0] <= now and len(out) < limit:
            when, _, fid = heapq.heappop(self._heap)
            if self._wake.get(fid) != when:
                continue  # superseded by an earlier wake-up
            del self._wake[fid]
            f = self.flights.get(fid)
            if f is None:
                continue
            status = derive_status(f, now)
            if status != f.status:
                out.append((fid, {"status": status}))
                self.flights[fid] = replace(f, status=status)
            self._schedule_wake(self.flights[fid], now)
        return out

    # ---- events -----------------------------------------------------------------------------

    def _increment(self, level: int) -> int:
        minutes = math.exp(self.rng.gauss(math.log(DELAY_MEDIAN_MIN[level]), DELAY_SIGMA))
        return min(MAX_INCREMENT_MIN, _round5(minutes))

    def _shift(self, f: Flight, minutes: int, now: datetime) -> dict:
        delta = timedelta(minutes=minutes)
        moved = replace(f, est_dep=f.est_dep + delta, est_arr=f.est_arr + delta)
        fields = {
            "est_dep": moved.est_dep,
            "est_arr": moved.est_arr,
            "status": derive_status(moved, now),
        }
        self.flights[f.flight_id] = replace(moved, status=fields["status"])
        self._schedule_wake(self.flights[f.flight_id], now)
        return fields

    def _flight_level(self, f: Flight, levels: dict[str, int]) -> int:
        return max(levels.get(f.origin, 0), levels.get(f.destination, 0))

    def _knock_on(self, f: Flight, increment: int, now: datetime, levels: dict) -> list[tuple[str, dict]]:
        """Outbound flights from `f`'s destination that leave soon after it lands are delayed too."""
        out: list[tuple[str, dict]] = []
        entries = self._by_origin[f.destination]
        lo = f.sched_arr
        hi = f.sched_arr + timedelta(minutes=KNOCK_ON_WINDOW_MIN)
        i = bisect.bisect_left(entries, (lo, ""))
        candidates = []
        while i < len(entries) and entries[i][0] <= hi and len(candidates) < 12:
            g = self._valid_ground(entries[i][1], now, False)
            if g is not None and g.flight_id != f.flight_id:
                candidates.append(g)
            i += 1
        for g in self.rng.sample(candidates, min(2, len(candidates))):
            minutes = _round5(increment * self.rng.uniform(0.5, 1.0))
            out.append((g.flight_id, self._shift(g, minutes, now)))
        return out

    def tick(self, now: datetime, n: int) -> list[Change]:
        """About `n` changes for time `now`: due status changes, new flights, then random events.

        Changes to one flight within a tick are merged into a single UpdateFlight, so the list is
        what a transaction would write and `len()` is the count that rate accounting uses.
        """
        pending: dict[str, dict] = {}
        new_flights: list[NewFlight] = []
        bookings: list[NewBooking] = []

        def merge(fid: str, fields: dict) -> None:
            pending.setdefault(fid, {}).update(fields)

        def size() -> int:
            return len(pending) + len(new_flights) + len(bookings)

        for fid, fields in self._due_status_changes(now, n):
            merge(fid, fields)
            self.counts["status"] += 1

        new_flights += self._top_up(now)
        levels = self._levels(now)
        guard = 0
        while size() < n and guard < 4 * n + 20:
            guard += 1
            kind = self.rng.choices(EVENT_KINDS, weights=EVENT_WEIGHTS)[0]
            if kind == "new_booking":
                b = self.make_booking(now)
                if b is not None:
                    bookings.append(b)
                    self.counts["new_booking"] += 1
                continue
            f = self._pick_ground(now, levels, stormy=kind != "gate_change")
            if f is None:
                continue
            f = self.flights[f.flight_id]
            if kind == "gate_change":
                gate = random_gate(self.rng)
                if gate == f.gate:
                    continue
                self.flights[f.flight_id] = replace(f, gate=gate)
                merge(f.flight_id, {"gate": gate})
                self.counts["gate_change"] += 1
            elif kind == "recover":
                late = int((f.est_dep - f.sched_dep).total_seconds() // 60)
                if late < 15:
                    continue
                minutes = -min(late, self.rng.choice((15, 20, 30)))
                merge(f.flight_id, self._shift(f, minutes, now))
                self.counts["recover"] += 1
            else:
                level = self._flight_level(f, levels)
                if kind == "cancellation" and self.rng.random() < CANCEL_ACCEPT[level]:
                    self.flights[f.flight_id] = replace(f, status=CANCELLED)
                    merge(f.flight_id, {"status": CANCELLED})
                    self.counts["cancellation"] += 1
                    continue
                inc = self._increment(level)
                merge(f.flight_id, self._shift(f, inc, now))
                self.counts["delay"] += 1
                if inc >= KNOCK_ON_MIN_DELAY and self.rng.random() < KNOCK_ON_PROBABILITY:
                    for fid, fields in self._knock_on(self.flights[f.flight_id], inc, now, levels):
                        merge(fid, fields)
                        self.counts["knock_on"] += 1

        if now - self._last_compact > timedelta(seconds=60):
            self.compact(now)
        changes: list[Change] = [*new_flights]
        changes += [UpdateFlight(fid, fields) for fid, fields in pending.items()]
        changes += bookings
        return changes

    def _top_up(self, now: datetime) -> list[NewFlight]:
        """Extend the schedule so that it always reaches the horizon."""
        target = now + timedelta(hours=self.cfg.horizon_hours)
        if target <= self._cursor:
            return []
        hours = (target - self._cursor).total_seconds() / 3600
        self._carry += hours * self._flights_per_hour
        count = int(self._carry)
        self._carry -= count
        out = []
        for _ in range(count):
            f = self._make_flight(self._departure(self._cursor, target))
            self._register(f, now)
            out.append(NewFlight(f))
        self._cursor = target
        self.counts["new_flight"] += len(out)
        return out

    def canary_change(self, token: str) -> UpdateFlight:
        """Set a canary flight's gate to `token`. The flight is picked round-robin; the change is
        otherwise like any other gate change, so it flows through the whole pipeline."""
        if not self.canaries:
            raise RuntimeError("no canary flights (canaries=0)")
        fid = self.canaries[self._canary_next % len(self.canaries)]
        self._canary_next += 1
        self.flights[fid] = replace(self.flights[fid], gate=token)
        self.counts["canary"] += 1
        return UpdateFlight(fid, {"gate": token})

    def compact(self, now: datetime) -> None:
        """Forget flights that ended long ago and drop stale index entries (bounded memory)."""
        self._last_compact = now
        cutoff = now - timedelta(minutes=self.cfg.keep_minutes)
        for fid in [
            fid
            for fid, f in self.flights.items()
            if f.status in (ARRIVED, CANCELLED) and f.est_arr < cutoff and fid not in self._canary_set
        ]:
            del self.flights[fid]
            self._wake.pop(fid, None)
        for lists in (self._ground_origin, self._ground_dest):
            for airport, pool in lists.items():
                lists[airport] = [
                    fid for fid in pool if (f := self.flights.get(fid)) and f.est_dep > now
                ]
        for airport, entries in self._by_origin.items():
            self._by_origin[airport] = [e for e in entries if e[1] in self.flights]

    # ---- accounting helpers -----------------------------------------------------------------

    @staticmethod
    def rows_of(changes: list[Change]) -> int:
        """Rows a list of changes writes to Postgres (a booking is one row plus its segments)."""
        rows = 0
        for c in changes:
            rows += 1 + len(c.booking.flight_ids) if isinstance(c, NewBooking) else 1
        return rows
