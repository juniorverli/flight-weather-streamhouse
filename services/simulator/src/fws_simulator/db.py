"""Postgres side: load state, write changes, prune. The only module that touches the database."""

from __future__ import annotations

from collections.abc import Sequence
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


# ---- the load profile: batched writes -------------------------------------------------------
# The demo profile's `write_changes` runs one statement per change. The load profile writes a
# whole tick in one transaction, with `executemany` (psycopg 3 sends those in pipeline mode).


def set_synchronous_commit(conn: psycopg.Connection, on: bool) -> None:
    """Session-level. Off means a crash can lose the last few hundred milliseconds of commits;
    it does not affect what logical replication sees. Default is on, so a run measures honest
    commits; turn it off only to find out how much the fsync costs."""
    with conn.cursor() as cur:
        cur.execute(f"SET synchronous_commit = {'on' if on else 'off'}")
    conn.commit()


def write_batch(conn: psycopg.Connection, changes: Sequence[Change]) -> int:
    """Write `changes` in one transaction and return the number of rows touched.

    Order matters for the foreign keys: new flights, then flight updates, then bookings and
    their segments. Updates are grouped by the set of columns they set. Callers must not pass
    two updates for the same flight (the load generator merges them), because grouping does not
    preserve their relative order.
    """
    new_flights: list[tuple] = []
    updates: dict[tuple[str, ...], list[tuple]] = {}
    bookings: list[tuple] = []
    segments: list[tuple] = []
    for change in changes:
        match change:
            case NewFlight(f):
                new_flights.append(
                    (f.flight_id, f.flight_no, f.origin, f.destination, f.sched_dep,
                     f.sched_arr, f.est_dep, f.est_arr, f.status, f.gate)
                )  # fmt: skip
            case UpdateFlight(flight_id, fields):
                bad = set(fields) - UPDATABLE
                if bad:
                    raise ValueError(f"cannot update columns: {sorted(bad)}")
                cols = tuple(sorted(fields))
                updates.setdefault(cols, []).append((*(fields[c] for c in cols), flight_id))
            case NewBooking(b):
                bookings.append((b.booking_id, b.passenger_id, b.passenger_name, b.loyalty_tier))
                segments += [(b.booking_id, no, fid) for no, fid in enumerate(b.flight_ids, start=1)]
    rows = 0
    try:
        with conn.cursor() as cur:
            if new_flights:
                cur.executemany(
                    f"INSERT INTO flights ({FLIGHT_COLUMNS}) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)",
                    new_flights,
                )
                rows += len(new_flights)
            for cols, params in updates.items():
                assignments = ", ".join(f"{c} = %s" for c in cols)
                cur.executemany(
                    f"UPDATE flights SET {assignments}, updated_at = now() WHERE flight_id = %s",
                    params,
                )
                rows += len(params)
            if bookings:
                cur.executemany(
                    "INSERT INTO bookings (booking_id, passenger_id, passenger_name, loyalty_tier) "
                    "VALUES (%s,%s,%s,%s)",
                    bookings,
                )
                cur.executemany(
                    "INSERT INTO booking_segments (booking_id, segment_no, flight_id) VALUES (%s,%s,%s)",
                    segments,
                )
                rows += len(bookings) + len(segments)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return rows


def prune_batch(conn: psycopg.Connection, now: datetime, keep_minutes: int, limit: int = 2000) -> int:
    """Like `prune`, but deletes at most `limit` bookings and `limit` flights per call so that a
    big backlog never becomes one huge transaction. The deletes flow through CDC as usual."""
    with conn.cursor() as cur:
        cur.execute(
            """
            DELETE FROM bookings WHERE booking_id IN (
                SELECT b.booking_id FROM bookings b WHERE NOT EXISTS (
                    SELECT 1 FROM booking_segments s JOIN flights f USING (flight_id)
                    WHERE s.booking_id = b.booking_id
                      AND f.est_arr > %s - make_interval(mins => %s))
                LIMIT %s)
            """,
            (now, keep_minutes, limit),
        )
        deleted = cur.rowcount
        cur.execute(
            """
            DELETE FROM flights WHERE flight_id IN (
                SELECT f.flight_id FROM flights f
                WHERE f.est_arr < %s - make_interval(mins => %s)
                  AND f.flight_no NOT LIKE 'SHC%%'
                  AND NOT EXISTS (SELECT 1 FROM booking_segments s WHERE s.flight_id = f.flight_id)
                LIMIT %s)
            """,
            (now, keep_minutes, limit),
        )
        deleted += cur.rowcount
    conn.commit()
    return deleted


def load_flights(conn: psycopg.Connection) -> list[Flight]:
    with conn.cursor() as cur:
        cur.execute(f"SELECT {FLIGHT_COLUMNS} FROM flights")
        rows = [Flight(*row) for row in cur.fetchall()]
    conn.commit()
    return rows


def next_booking_serial(conn: psycopg.Connection) -> int:
    """One past the highest `BK<digits>` booking id (the load profile numbers its bookings)."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COALESCE(MAX(substr(booking_id, 3)::bigint), 0) + 1 FROM bookings "
            "WHERE booking_id ~ '^BK[0-9]+$'"
        )
        (serial,) = cur.fetchone()
    conn.commit()
    return int(serial)


def counts(conn: psycopg.Connection) -> dict[str, int]:
    with conn.cursor() as cur:
        out = {}
        for table in ("flights", "bookings", "booking_segments"):
            cur.execute(f"SELECT count(*) FROM {table}")  # noqa: S608 (fixed table names)
            out[table] = cur.fetchone()[0]
    conn.commit()
    return out


def delete_all(conn: psycopg.Connection) -> None:
    """Empty the tables with DELETE (not TRUNCATE) so the deletes reach Kafka and the lake through
    CDC. TRUNCATE is not captured by the CDC job, which would leave stale rows downstream."""
    with conn.cursor() as cur:
        cur.execute("DELETE FROM bookings")  # segments go with them (ON DELETE CASCADE)
        cur.execute("DELETE FROM flights")
    conn.commit()
