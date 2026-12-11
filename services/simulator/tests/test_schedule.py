import random
from datetime import UTC, datetime, timedelta

from streamhouse_simulator.model import AIRPORT_BY_IATA, NewBooking, NewFlight
from streamhouse_simulator.schedule import (
    MAX_SCHEDULED_CONNECTION_MIN,
    MIN_SCHEDULED_CONNECTION_MIN,
    block_minutes,
    initial_changes,
    top_up_changes,
)
from streamhouse_simulator.world import World

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def build(seed=1, flights=30, bookings=200):
    world = World()
    changes = initial_changes(random.Random(seed), world, NOW, flights, bookings)
    world.apply_all(changes)
    return world, changes


def test_same_seed_gives_same_schedule():
    _, a = build(seed=5)
    _, b = build(seed=5)
    assert a == b


def test_flights_are_well_formed():
    world, _ = build()
    assert len(world.flights) >= 30
    for f in world.flights.values():
        assert f.origin != f.destination
        assert f.origin in AIRPORT_BY_IATA and f.destination in AIRPORT_BY_IATA
        assert f.sched_arr > f.sched_dep
        assert f.est_dep == f.sched_dep and f.est_arr == f.sched_arr
        assert f.status == "SCHEDULED"
        assert f.flight_id == f"{f.flight_no}-{f.sched_dep:%Y%m%d}"
    assert len({f.flight_no for f in world.flights.values()}) == len(world.flights)


def test_seed_flights_depart_in_the_future():
    world, _ = build()
    assert min(f.sched_dep for f in world.flights.values()) > NOW


def test_bookings_reference_real_flights_and_form_valid_connections():
    world, _ = build()
    assert len(world.bookings) == 200
    multi = 0
    for b in world.bookings.values():
        assert 1 <= len(b.flight_ids) <= 3
        legs = [world.flights[fid] for fid in b.flight_ids]
        for a, nxt in zip(legs, legs[1:], strict=False):
            multi += 1
            assert a.destination == nxt.origin, "legs must connect at the same airport"
            gap = (nxt.sched_dep - a.sched_arr).total_seconds() / 60
            assert MIN_SCHEDULED_CONNECTION_MIN <= gap <= MAX_SCHEDULED_CONNECTION_MIN
            assert nxt.destination != a.origin, "no immediate return to the previous airport"
    assert multi > 50, "the demo needs plenty of connections"


def test_passenger_ids_and_booking_ids_are_unique():
    world, _ = build()
    assert len({b.passenger_id for b in world.bookings.values()}) == len(world.bookings)
    assert len(world.bookings) == len({b.booking_id for b in world.bookings.values()})


def test_flights_come_before_bookings_in_the_change_list():
    # The database foreign keys need this order.
    _, changes = build()
    first_booking = next(i for i, c in enumerate(changes) if isinstance(c, NewBooking))
    assert all(isinstance(c, NewFlight) for c in changes[:first_booking])


def test_block_time_is_plausible():
    rng = random.Random(0)
    lhr_ams = block_minutes("LHR", "AMS", rng)
    lhr_fco = block_minutes("LHR", "FCO", rng)
    assert 55 <= lhr_ams <= 95
    assert lhr_fco > lhr_ams
    assert lhr_fco % 5 == 0


def test_top_up_only_when_schedule_runs_dry():
    world, _ = build(flights=30)
    assert top_up_changes(random.Random(2), world, NOW, min_upcoming=5) == []
    much_later = NOW + timedelta(days=2)
    assert top_up_changes(random.Random(2), world, much_later, min_upcoming=5) != []
