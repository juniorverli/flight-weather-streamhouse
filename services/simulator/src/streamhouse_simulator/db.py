"""Postgres side: load state, write changes, prune. The only module that touches the database."""

from __future__ import annotations

from datetime import datetime

import psycopg

from .model import Booking, Change, Flight, NewBooking, NewFlight, UpdateFlight
from .world import World

FLIGHT_COLUMNS = "flight_id, flight_no, origin, destination, sched_dep, sched_arr, est_dep, est_arr, status, gate"
UPDATABLE = {"est_dep", "est_arr", "status", "gate"}


def connect(url: str) -> psycopg.Connection:
    return psycopg.connect(url, autocommit=False)


def load_world(conn: psycopg.Connection) -> World:
    world = World()
    with conn.cursor() as cur:
        cur.execute(f"SELECT {FLIGHT_COLUMNS} FROM flights")
        for row in cur.fetchall():
            f = Flight(*row)
            world.flights[f.flight_id] = f
        cur.execute("SELECT booking_id, passenger_id, passenger_name, loyalty_tier FROM bookings")
        for bid, pid, name, tier in cur.fetchall():
            world.bookings[bid] = Booking(bid, pid, name, tier)
        cur.execute(
            "SELECT booking_id, flight_id FROM booking_segments ORDER BY booking_id, segment_no"
        )
        for bid, fid in cur.fetchall():
            if bid in world.bookings:
                world.bookings[bid].flight_ids.append(fid)
    conn.commit()
    return world


def write_changes(conn: psycopg.Connection, changes: list[Change]) -> None:
    """Apply changes in one transaction (flights before bookings, as the foreign keys need)."""
    with conn.cursor() as cur:
        for change in changes:
            match change:
                case NewFlight(f):
                    cur.execute(
                        f"INSERT INTO flights ({FLIGHT_COLUMNS}) "
                        "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                        (f.flight_id, f.flight_no, f.origin, f.destination, f.sched_dep,
                         f.sched_arr, f.est_dep, f.est_arr, f.status, f.gate),
                    )  # fmt: skip
                case UpdateFlight(flight_id, fields):
                    bad = set(fields) - UPDATABLE
                    if bad:
                        raise ValueError(f"cannot update columns: {sorted(bad)}")
                    assignments = ", ".join(f"{col} = %s" for col in fields)
                    cur.execute(
                        f"UPDATE flights SET {assignments}, updated_at = now() WHERE flight_id = %s",
                        (*fields.values(), flight_id),
                    )
                case NewBooking(b):
                    cur.execute(
                        "INSERT INTO bookings (booking_id, passenger_id, passenger_name, loyalty_tier) "
                        "VALUES (%s,%s,%s,%s)",
                        (b.booking_id, b.passenger_id, b.passenger_name, b.loyalty_tier),
                    )
                    for no, flight_id in enumerate(b.flight_ids, start=1):
                        cur.execute(
                            "INSERT INTO booking_segments (booking_id, segment_no, flight_id) "
                            "VALUES (%s,%s,%s)",
                            (b.booking_id, no, flight_id),
                        )
    conn.commit()


def prune(conn: psycopg.Connection, now: datetime, keep_minutes: int = 120) -> int:
    """Delete bookings whose journey ended long ago, then flights nobody is booked on.
    The deletes flow through CDC like any other change."""
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM bookings b WHERE NOT EXISTS (
                SELECT 1 FROM booking_segments s JOIN flights f USING (flight_id)
                WHERE s.booking_id = b.booking_id
                  AND f.est_arr > %s - make_interval(mins => %s))
            """,
            (now, keep_minutes),
        )
        deleted = cur.rowcount
        cur.execute(
            """
            DELETE FROM flights f
            WHERE f.est_arr < %s - make_interval(mins => %s)
              AND NOT EXISTS (SELECT 1 FROM booking_segments s WHERE s.flight_id = f.flight_id)
            """,
            (now, keep_minutes),
        )
        deleted += cur.rowcount
    conn.commit()
    return deleted


def reset(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute("TRUNCATE booking_segments, bookings, flights")
    conn.commit()
