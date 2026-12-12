"""Rate pacing and rate accounting for the load profile. Pure: time is passed in."""

from __future__ import annotations

from dataclasses import dataclass, field


class Pacer:
    """Token bucket that says how many changes are due now to hold `rate` changes per second.

    If the writer falls behind, credit piles up only to `max_backlog_s` seconds' worth; whatever
    would have been owed beyond that is dropped and counted in `dropped`. A run that drops
    changes did not reach its target rate, and the report says so instead of hiding it.
    """

    def __init__(self, rate: float, start: float, max_batch: int = 2000, max_backlog_s: float = 1.0):
        if rate <= 0:
            raise ValueError("rate must be positive")
        self.rate = float(rate)
        self.max_batch = max_batch
        self.max_backlog_s = max_backlog_s
        self._last = start
        self._credit = 0.0
        self.dropped = 0.0

    def set_rate(self, rate: float, now: float) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        self._credit += self.rate * max(0.0, now - self._last)
        self._last = now
        self._credit = min(self._credit, rate * self.max_backlog_s)  # do not carry a burst over
        self.rate = float(rate)

    def due(self, now: float) -> int:
        self._credit += self.rate * max(0.0, now - self._last)
        self._last = now
        cap = self.rate * self.max_backlog_s
        if self._credit > cap:
            self.dropped += self._credit - cap
            self._credit = cap
        n = min(int(self._credit), self.max_batch)
        self._credit -= n
        return n


@dataclass
class RateMeter:
    """Counts what was actually written, per second of the clock it is given.

    `changes` are the Change objects written (a booking is one change but several rows);
    `rows` are the rows touched in Postgres. Both are reported so nobody has to guess.
    """

    _changes: dict[int, int] = field(default_factory=dict)
    _rows: dict[int, int] = field(default_factory=dict)
    total_changes: int = 0
    total_rows: int = 0

    def record(self, at: float, changes: int, rows: int) -> None:
        second = int(at)
        self._changes[second] = self._changes.get(second, 0) + changes
        self._rows[second] = self._rows.get(second, 0) + rows
        self.total_changes += changes
        self.total_rows += rows

    def changes_between(self, start: float, end: float) -> int:
        return sum(v for s, v in self._changes.items() if start <= s < end)

    def rows_between(self, start: float, end: float) -> int:
        return sum(v for s, v in self._rows.items() if start <= s < end)

    def rate_between(self, start: float, end: float) -> tuple[float, float]:
        """(changes per second, rows per second) over [start, end). Whole seconds only."""
        span = int(end) - int(start)
        if span <= 0:
            return 0.0, 0.0
        return (
            self.changes_between(int(start), int(end)) / span,
            self.rows_between(int(start), int(end)) / span,
        )
