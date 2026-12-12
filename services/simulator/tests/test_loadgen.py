"""First tests for the load profile (started, paused 2026-12-13). Only determinism, the pacer and
the config are covered so far; see STATUS.md for what is missing."""

from datetime import UTC, datetime

import pytest
from fws_simulator.loadgen import LoadGenerator
from fws_simulator.pacing import Pacer, RateMeter
from fws_simulator.profiles import LoadConfig, parse_steps, profile_from_env

NOW = datetime(2026, 12, 13, 9, 0, tzinfo=UTC)


def run(seed):
    cfg = LoadConfig(seed=seed, flights=400, canaries=20, bookings=300, passengers=1000)
    gen = LoadGenerator(cfg, NOW)
    flights = [c.flight.flight_id for c in gen.initial_flights(NOW)]
    bookings = [b.booking.booking_id for chunk in gen.initial_bookings(NOW) for b in chunk]
    ticks = [gen.tick(NOW.replace(second=i), 100) for i in range(10)]
    return flights, bookings, [[repr(c) for c in t] for t in ticks]


def test_same_seed_same_stream():
    assert run(7) == run(7)
    assert run(7) != run(8)


def test_tick_returns_about_the_requested_count():
    gen = LoadGenerator(LoadConfig(seed=1, flights=400, canaries=20), NOW)
    gen.initial_flights(NOW)
    assert len(gen.tick(NOW, 150)) == 150


def test_pacer_holds_the_rate_and_counts_what_it_drops():
    pacer = Pacer(rate=500, start=0.0)
    total = sum(pacer.due(t / 10) for t in range(1, 101))  # 10 s in 100 ms steps
    assert total == pytest.approx(5000, abs=2)
    slow = Pacer(rate=500, start=0.0)
    assert slow.due(5.0) == 500 and slow.dropped == pytest.approx(2000)  # 1 s backlog cap


def test_rate_meter_counts_whole_seconds():
    meter = RateMeter()
    for t in (0.1, 0.6, 1.2, 1.9):
        meter.record(t, 10, 15)
    assert meter.rate_between(0, 2) == (20.0, 30.0)


def test_profile_and_steps_validation():
    assert profile_from_env({}) == "demo"
    assert profile_from_env({"FWS_LOAD_PROFILE": "LOAD"}) == "load"
    with pytest.raises(ValueError):
        profile_from_env({"FWS_LOAD_PROFILE": "huge"})
    assert parse_steps("100, 500,1000") == (100, 500, 1000)
    with pytest.raises(ValueError):
        parse_steps("500,100")
