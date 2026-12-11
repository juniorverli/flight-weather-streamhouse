"""Command line entry point: `streamhouse-sim seed|run|delay|cancel`."""

from __future__ import annotations

import argparse
import logging
import os
import random
import time
from datetime import UTC, datetime

from . import db
from .events import cancel_flight, delay_flight, progress_statuses, random_event
from .model import Change
from .schedule import initial_changes, top_up_changes
from .world import World

log = logging.getLogger("streamhouse.sim")
DEFAULT_URL = "postgresql://postgres:postgres@localhost:5432/ops"


def _now() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


def _commit(conn, world: World, changes: list[Change]) -> None:
    if changes:
        db.write_changes(conn, changes)
        world.apply_all(changes)


def seed(conn, rng: random.Random, flights: int, bookings: int) -> World:
    world = db.load_world(conn)
    if world.flights:
        log.info("database already has %d flights, not seeding", len(world.flights))
        return world
    changes = initial_changes(rng, world, _now(), flights, bookings)
    _commit(conn, world, changes)
    log.info("seeded %d flights and %d bookings", len(world.flights), len(world.bookings))
    return world


def tick(conn, world: World, rng: random.Random, now: datetime) -> int:
    """One simulation step. Returns the number of changes written."""
    changes = progress_statuses(world, now)
    world.apply_all(changes)
    for _ in range(rng.choice((0, 1, 1, 2))):
        event = random_event(world, rng, now)
        world.apply_all(event)  # so a second event in the same tick sees the first
        changes += event
    topped_up = top_up_changes(rng, world, now)
    world.apply_all(topped_up)
    changes += topped_up
    if changes:
        db.write_changes(conn, changes)
    return len(changes)


def run(conn, rng: random.Random, interval: float, flights: int, bookings: int) -> None:
    world = seed(conn, rng, flights, bookings)
    last_prune = 0.0
    log.info("running: one tick every %.1fs", interval)
    while True:
        now = _now()
        try:
            written = tick(conn, world, rng, now)
            if written:
                log.info("tick: %d changes", written)
            if time.monotonic() - last_prune > 60:
                if db.prune(conn, now):
                    world = db.load_world(conn)
                last_prune = time.monotonic()
        except Exception:
            log.exception("tick failed, reloading state from the database")
            conn.rollback()
            world = db.load_world(conn)
        time.sleep(interval)


def _find_flight(world: World, ident: str):
    matches = [f for f in world.open_flights() if ident in (f.flight_id, f.flight_no)]
    if not matches:
        raise SystemExit(f"no open flight matches {ident!r}")
    return matches[0]


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="streamhouse-sim", description=__doc__)
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL", DEFAULT_URL))
    parser.add_argument("--seed", type=int, default=None, help="random seed (default: random)")
    sub = parser.add_subparsers(dest="cmd", required=True)

    for name in ("seed", "run"):
        p = sub.add_parser(
            name,
            help="populate an empty database"
            if name == "seed"
            else "seed if empty, then keep generating events",
        )
        p.add_argument("--flights", type=int, default=40, help="initial seed flights")
        p.add_argument("--bookings", type=int, default=400, help="initial bookings")
        if name == "run":
            p.add_argument("--interval", type=float, default=2.0, help="seconds between ticks")
    sub.add_parser("reset", help="delete all flights and bookings")
    p = sub.add_parser("delay", help="delay one flight now (demo helper)")
    p.add_argument("flight", help="flight id or flight number, e.g. SH101")
    p.add_argument("--minutes", type=int, required=True)
    p = sub.add_parser("cancel", help="cancel one flight now (demo helper)")
    p.add_argument("flight")

    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    rng = random.Random(args.seed)
    conn = _connect_with_retry(args.database_url)
    if args.cmd == "seed":
        seed(conn, rng, args.flights, args.bookings)
    elif args.cmd == "run":
        run(conn, rng, args.interval, args.flights, args.bookings)
    elif args.cmd == "reset":
        db.reset(conn)
    else:
        world = db.load_world(conn)
        flight = _find_flight(world, args.flight)
        change = (
            delay_flight(flight, args.minutes, _now())
            if args.cmd == "delay"
            else cancel_flight(flight)
        )
        _commit(conn, world, [change])
        log.info("applied %s to %s", args.cmd, flight.flight_id)


def _connect_with_retry(url: str, attempts: int = 30):
    for attempt in range(attempts):
        try:
            return db.connect(url)
        except Exception as exc:  # database still starting
            if attempt == attempts - 1:
                raise
            log.warning("database not ready (%s), retrying", exc)
            time.sleep(2)


if __name__ == "__main__":
    main()
