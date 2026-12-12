"""Schedule and booking generation. Everything takes an explicit `random.Random` and `now`."""

from __future__ import annotations

import random
from datetime import datetime, timedelta

from .model import (
    AIRPORT_BY_IATA,
    AIRPORTS,
    SCHEDULED,
    Booking,
    Change,
    Flight,
    NewBooking,
    NewFlight,
    distance_km,
)
from .world import World

MIN_SCHEDULED_CONNECTION_MIN = 50  # no itinerary is *sold* with less than this
MAX_SCHEDULED_CONNECTION_MIN = 150
# Rough turnaround buffer plus cruise at ~800 km/h.
_TAXI_AND_CLIMB_MIN = 30

FIRST_NAMES = (
    "Alex", "Sam", "Jordan", "Taylor", "Robin", "Charlie", "Morgan", "Jamie", "Casey", "Riley",
    "Noor", "Lena", "Mateo", "Ines", "Karl", "Sofia", "Jonas", "Elif", "Aiko", "Tomas",
)  # fmt: skip
LAST_NAMES = (
    "Ardent", "Brook", "Calder", "Dane", "Ellery", "Fenn", "Garrow", "Hale", "Ivers", "Jessop",
    "Kerr", "Lund", "Marsh", "Nyland", "Orme", "Pike", "Quill", "Rowan", "Sorel", "Thorne",
)  # fmt: skip


def _round5(dt: datetime) -> datetime:
    dt = dt.replace(second=0, microsecond=0)
    return dt - timedelta(minutes=dt.minute % 5)


def block_minutes(origin: str, destination: str, rng: random.Random) -> int:
    km = distance_km(AIRPORT_BY_IATA[origin], AIRPORT_BY_IATA[destination])
    return int(round((_TAXI_AND_CLIMB_MIN + km / 13.3 + rng.uniform(-5, 5)) / 5) * 5)


def random_gate(rng: random.Random) -> str:
    return f"{rng.choice('ABCDEF')}{rng.randint(1, 40)}"


def make_flight(
    rng: random.Random, number: int, origin: str, destination: str, dep: datetime
) -> Flight:
    dep = _round5(dep)
    arr = dep + timedelta(minutes=block_minutes(origin, destination, rng))
    flight_no = f"SH{number}"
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
        gate=random_gate(rng),
    )


def generate_flights(
    rng: random.Random,
    world: World,
    now: datetime,
    count: int,
    window_start_min: int,
    window_end_min: int,
) -> list[Flight]:
    """`count` seed flights departing in the window, each followed by 0-2 onward flights from its
    destination so that connectable pairs exist."""
    iatas = [a.iata for a in AIRPORTS]
    number = world.next_flight_number()
    out: list[Flight] = []
    for _ in range(count):
        origin, destination = rng.sample(iatas, 2)
        dep = now + timedelta(minutes=rng.randint(window_start_min, window_end_min))
        first = make_flight(rng, number, origin, destination, dep)
        number += 1
        out.append(first)
        for _ in range(rng.choice((0, 1, 1, 2))):
            onward_dest = rng.choice([i for i in iatas if i not in (first.destination, origin)])
            gap = rng.randint(MIN_SCHEDULED_CONNECTION_MIN, MAX_SCHEDULED_CONNECTION_MIN)
            onward = make_flight(
                rng,
                number,
                first.destination,
                onward_dest,
                first.sched_arr + timedelta(minutes=gap),
            )
            number += 1
            out.append(onward)
    return out


def make_booking(rng: random.Random, flights: list[Flight], first: Flight, serial: int) -> Booking:
    """Greedy itinerary: start on `first`, then keep connecting while a sellable onward flight
    exists (50-150 min scheduled connection, no return to the previous airport)."""
    legs = [first]
    while len(legs) < 3 and rng.random() < 0.75:
        last = legs[-1]
        came_from = last.origin
        options = [
            f
            for f in flights
            if f.origin == last.destination
            and f.destination not in (came_from, last.destination)
            and MIN_SCHEDULED_CONNECTION_MIN
            <= (f.sched_dep - last.sched_arr).total_seconds() / 60
            <= MAX_SCHEDULED_CONNECTION_MIN
        ]
        if not options:
            break
        legs.append(rng.choice(options))
    code = "".join(rng.choice("ABCDEFGHJKLMNPQRSTUVWXYZ23456789") for _ in range(6))
    tier = rng.choices(("NONE", "SILVER", "GOLD"), weights=(70, 22, 8))[0]
    return Booking(
        booking_id=f"BK{code}",
        passenger_id=f"P{serial:06d}",
        passenger_name=f"{rng.choice(FIRST_NAMES)} {rng.choice(LAST_NAMES)}",
        loyalty_tier=tier,
        flight_ids=[f.flight_id for f in legs],
    )


def initial_changes(
    rng: random.Random, world: World, now: datetime, n_flights: int = 40, n_bookings: int = 400
) -> list[Change]:
    """Changes that populate an empty database. Flights depart 40-420 minutes from `now`."""
    flights = generate_flights(rng, world, now, n_flights, 40, 420)
    changes: list[Change] = [NewFlight(f) for f in flights]
    serial = world.next_passenger_serial()
    for i in range(n_bookings):
        # Prefer flights that have an onward flight, i.e. start on a flight that is not the last
        # one of the day somewhere: any flight works, make_booking decides.
        first = rng.choice(flights)
        changes.append(NewBooking(make_booking(rng, flights, first, serial + i)))
    return changes


def top_up_changes(
    rng: random.Random, world: World, now: datetime, min_upcoming: int = 25
) -> list[Change]:
    """When the schedule runs dry, add flights departing 3-8 hours out and some bookings on them."""
    upcoming = world.upcoming(now)
    if len(upcoming) >= min_upcoming:
        return []
    flights = generate_flights(rng, world, now, 10, 180, 480)
    changes: list[Change] = [NewFlight(f) for f in flights]
    serial = world.next_passenger_serial()
    for i in range(100):
        first = rng.choice(flights)
        changes.append(NewBooking(make_booking(rng, flights, first, serial + i)))
    return changes
