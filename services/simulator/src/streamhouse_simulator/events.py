"""Status progression and random operational events. Pure: returns changes, writes nothing."""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from .model import (
    ARRIVED,
    BOARDING,
    BOARDING_LEAD_MIN,
    CANCELLED,
    DELAYED,
    DEPARTED,
    SCHEDULED,
    Change,
    Flight,
    NewBooking,
    UpdateFlight,
)
from .schedule import make_booking, random_gate
from .world import World

EVENT_WEIGHTS = {
    "delay": 40,
    "recover": 10,
    "gate_change": 25,
    "new_booking": 22,
    "cancellation": 3,
}
DELAY_CHOICES = (15, 20, 30, 45, 60, 90, 120)
DELAY_WEIGHTS = (30, 20, 20, 12, 10, 5, 3)


def derive_status(f: Flight, now: datetime) -> str:
    """The status a flight should have at `now`, given its estimates."""
    if f.status == CANCELLED:
        return CANCELLED
    if now >= f.est_arr:
        return ARRIVED
    if now >= f.est_dep:
        return DEPARTED
    if now >= f.est_dep - timedelta(minutes=BOARDING_LEAD_MIN):
        return BOARDING
    return DELAYED if f.est_dep > f.sched_dep else SCHEDULED


def progress_statuses(world: World, now: datetime) -> list[Change]:
    out: list[Change] = []
    for f in world.flights.values():
        status = derive_status(f, now)
        if status != f.status:
            out.append(UpdateFlight(f.flight_id, {"status": status}))
    return out


def delay_flight(f: Flight, minutes: int, now: datetime) -> UpdateFlight:
    delta = timedelta(minutes=minutes)
    moved = Flight(**{**f.__dict__, "est_dep": f.est_dep + delta, "est_arr": f.est_arr + delta})
    return UpdateFlight(
        f.flight_id,
        {"est_dep": moved.est_dep, "est_arr": moved.est_arr, "status": derive_status(moved, now)},
    )


def cancel_flight(f: Flight) -> UpdateFlight:
    return UpdateFlight(f.flight_id, {"status": CANCELLED})


def _pick(rng: random.Random, flights: list[Flight]) -> Flight | None:
    return rng.choice(flights) if flights else None


def random_event(world: World, rng: random.Random, now: datetime) -> list[Change]:
    """One random operational event. May return nothing if no flight is eligible."""
    kind = rng.choices(list(EVENT_WEIGHTS), weights=list(EVENT_WEIGHTS.values()))[0]
    # Only flights that have not left the gate can be changed.
    ground = [f for f in world.open_flights() if f.est_dep > now]
    if kind == "delay":
        f = _pick(rng, ground)
        if f is None:
            return []
        minutes = rng.choices(DELAY_CHOICES, weights=DELAY_WEIGHTS)[0]
        return [delay_flight(f, minutes, now)]
    if kind == "recover":
        late = [f for f in ground if f.delay_min >= 15]
        f = _pick(rng, late)
        if f is None:
            return []
        minutes = -min(f.delay_min, rng.choice((15, 20, 30)))
        return [delay_flight(f, minutes, now)]
    if kind == "gate_change":
        f = _pick(rng, ground)
        if f is None:
            return []
        gate = random_gate(rng)
        while gate == f.gate:
            gate = random_gate(rng)
        return [UpdateFlight(f.flight_id, {"gate": gate})]
    if kind == "cancellation":
        candidates = [
            f
            for f in ground
            if f.status in (SCHEDULED, DELAYED) and f.est_dep > now + timedelta(minutes=45)
        ]
        f = _pick(rng, candidates)
        return [cancel_flight(f)] if f else []
    # new_booking
    sellable = [
        f
        for f in ground
        if f.status in (SCHEDULED, DELAYED) and f.est_dep > now + timedelta(minutes=60)
    ]
    first = _pick(rng, sellable)
    if first is None:
        return []
    return [NewBooking(make_booking(rng, sellable, first, world.next_passenger_serial()))]
