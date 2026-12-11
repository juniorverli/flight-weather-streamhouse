import random
from datetime import UTC, datetime, timedelta

from streamhouse_simulator.events import (
    cancel_flight,
    delay_flight,
    derive_status,
    progress_statuses,
    random_event,
)
from streamhouse_simulator.model import NewBooking, UpdateFlight
from streamhouse_simulator.schedule import initial_changes
from streamhouse_simulator.world import World

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


def world_with_schedule(seed=3):
    world = World()
    world.apply_all(initial_changes(random.Random(seed), world, NOW, 30, 150))
    return world


def a_flight(world):
    return world.open_flights()[0]


def test_status_follows_the_clock():
    f = a_flight(world_with_schedule())
    assert derive_status(f, f.est_dep - timedelta(hours=2)) == "SCHEDULED"
    assert derive_status(f, f.est_dep - timedelta(minutes=29)) == "BOARDING"
    assert derive_status(f, f.est_dep + timedelta(minutes=1)) == "DEPARTED"
    assert derive_status(f, f.est_arr + timedelta(minutes=1)) == "ARRIVED"


def test_cancelled_is_terminal():
    f = a_flight(world_with_schedule())
    f.status = "CANCELLED"
    for offset in (-300, 0, 600):
        assert derive_status(f, f.est_dep + timedelta(minutes=offset)) == "CANCELLED"


def test_delay_moves_both_estimates_and_marks_the_flight_delayed():
    f = a_flight(world_with_schedule())
    change = delay_flight(f, 60, f.est_dep - timedelta(hours=3))
    assert change.fields["est_dep"] == f.est_dep + timedelta(minutes=60)
    assert change.fields["est_arr"] == f.est_arr + timedelta(minutes=60)
    assert change.fields["status"] == "DELAYED"


def test_negative_delay_back_to_schedule_clears_the_delayed_status():
    world = world_with_schedule()
    f = a_flight(world)
    early = f.est_dep - timedelta(hours=3)
    world.apply(delay_flight(f, 30, early))
    f = world.flights[f.flight_id]
    assert f.status == "DELAYED"
    world.apply(delay_flight(f, -30, early))
    assert world.flights[f.flight_id].status == "SCHEDULED"


def test_cancel_only_changes_the_status():
    f = a_flight(world_with_schedule())
    assert cancel_flight(f) == UpdateFlight(f.flight_id, {"status": "CANCELLED"})


def test_progress_statuses_reports_only_real_changes():
    world = world_with_schedule()
    assert progress_statuses(world, NOW) == []
    late = max(f.est_arr for f in world.flights.values()) + timedelta(minutes=1)
    updates = progress_statuses(world, late)
    assert len(updates) == len(world.flights)
    assert {u.fields["status"] for u in updates} == {"ARRIVED"}


def test_random_events_never_touch_flights_that_have_left_or_are_cancelled():
    rng = random.Random(11)
    world = world_with_schedule()
    now = NOW + timedelta(hours=2)  # some flights have departed by now
    world.apply_all(progress_statuses(world, now))
    frozen = {f.flight_id: f for f in world.flights.values() if f.status in ("DEPARTED", "ARRIVED")}
    assert frozen, "test needs some departed flights"
    touched = set()
    for _ in range(600):
        changes = random_event(world, rng, now)
        for c in changes:
            if isinstance(c, UpdateFlight):
                touched.add(c.flight_id)
        world.apply_all(changes)
        world.apply_all(progress_statuses(world, now))
    assert touched, "events should have happened"
    assert not touched & set(frozen)
    for fid, before in frozen.items():
        assert world.flights[fid].est_dep == before.est_dep


def test_cancelled_flights_stay_cancelled_and_are_not_sold():
    rng = random.Random(4)
    world = world_with_schedule()
    for _ in range(1500):
        changes = random_event(world, rng, NOW)
        for c in changes:
            if isinstance(c, NewBooking):
                assert all(world.flights[fid].status != "CANCELLED" for fid in c.booking.flight_ids)
        world.apply_all(changes)
    cancelled = [f for f in world.flights.values() if f.status == "CANCELLED"]
    assert cancelled, "cancellations should occur over 1500 events"
    assert all(derive_status(f, NOW) == "CANCELLED" for f in cancelled)


def test_events_are_deterministic_for_a_seed():
    def run():
        rng = random.Random(9)
        world = world_with_schedule()
        out = []
        for _ in range(50):
            changes = random_event(world, rng, NOW)
            world.apply_all(changes)
            out += changes
        return out

    assert run() == run()


def test_delays_never_exceed_the_configured_choices():
    rng = random.Random(8)
    world = world_with_schedule()
    for _ in range(300):
        for c in random_event(world, rng, NOW):
            if isinstance(c, UpdateFlight) and "est_dep" in c.fields:
                before = world.flights[c.flight_id].est_dep
                assert abs((c.fields["est_dep"] - before).total_seconds()) <= 120 * 60
            world.apply(c)
