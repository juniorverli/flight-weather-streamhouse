"""The SQL the simulator writes, checked against a fake connection (no database needed)."""

import random
from datetime import UTC, datetime

import pytest
from streamhouse_simulator import db
from streamhouse_simulator.cli import tick
from streamhouse_simulator.model import UpdateFlight
from streamhouse_simulator.schedule import initial_changes
from streamhouse_simulator.world import World

NOW = datetime(2026, 12, 11, 12, 0, tzinfo=UTC)


class FakeCursor:
    def __init__(self, log):
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=()):
        self.log.append((" ".join(sql.split()), params))


class FakeConn:
    def __init__(self):
        self.statements = []
        self.commits = 0

    def cursor(self):
        return FakeCursor(self.statements)

    def commit(self):
        self.commits += 1

    def rollback(self):
        pass


def test_initial_schedule_is_written_flights_first_in_one_transaction():
    world = World()
    changes = initial_changes(random.Random(1), world, NOW, 5, 10)
    conn = FakeConn()
    db.write_changes(conn, changes)
    tables = [s[0].split()[2] for s in conn.statements]
    assert tables.index("bookings") > max(i for i, t in enumerate(tables) if t == "flights")
    assert conn.commits == 1


def test_update_sets_updated_at_and_binds_values():
    conn = FakeConn()
    db.write_changes(conn, [UpdateFlight("SH100-20261211", {"gate": "B7", "status": "DELAYED"})])
    sql, params = conn.statements[0]
    assert sql == (
        "UPDATE flights SET gate = %s, status = %s, updated_at = now() WHERE flight_id = %s"
    )
    assert params == ("B7", "DELAYED", "SH100-20261211")


def test_update_rejects_unknown_columns_so_sql_cannot_be_injected_through_field_names():
    conn = FakeConn()
    with pytest.raises(ValueError):
        db.write_changes(conn, [UpdateFlight("x", {"status = 'X', gate": "B7"})])
    assert conn.statements == []


def test_tick_writes_what_it_applied_to_the_world():
    rng = random.Random(6)
    world = World()
    world.apply_all(initial_changes(rng, world, NOW, 20, 50))
    conn = FakeConn()
    total = sum(tick(conn, world, rng, NOW) for _ in range(40))
    assert total > 0
    assert conn.commits > 0
    assert any(sql.startswith("UPDATE flights") for sql, _ in conn.statements)
