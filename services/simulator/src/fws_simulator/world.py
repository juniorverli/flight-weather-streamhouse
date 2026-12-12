"""In-memory mirror of what the simulator has written. The simulator is the only writer."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from .model import (
    ARRIVED,
    CANCELLED,
    OPEN_STATUSES,
    Booking,
    Change,
    Flight,
    NewBooking,
    NewFlight,
    UpdateFlight,
    apply_to_flight,
)


@dataclass
class World:
    flights: dict[str, Flight] = field(default_factory=dict)
    bookings: dict[str, Booking] = field(default_factory=dict)

    def apply(self, change: Change) -> None:
        match change:
            case NewFlight(flight):
                self.flights[flight.flight_id] = flight
            case NewBooking(booking):
                self.bookings[booking.booking_id] = booking
            case UpdateFlight(flight_id, fields):
                self.flights[flight_id] = apply_to_flight(self.flights[flight_id], fields)

    def apply_all(self, changes: list[Change]) -> None:
        for change in changes:
            self.apply(change)

    def open_flights(self) -> list[Flight]:
        return sorted(
            (f for f in self.flights.values() if f.status in OPEN_STATUSES),
            key=lambda f: f.est_dep,
        )

    def upcoming(self, now: datetime) -> list[Flight]:
        return [f for f in self.open_flights() if f.est_dep > now]

    def next_flight_number(self) -> int:
        numbers = [int(f.flight_no[2:]) for f in self.flights.values() if f.flight_no[2:].isdigit()]
        return max(numbers, default=99) + 1

    def next_passenger_serial(self) -> int:
        numbers = [
            int(b.passenger_id[1:]) for b in self.bookings.values() if b.passenger_id[1:].isdigit()
        ]
        return max(numbers, default=0) + 1

    def prunable_flight_ids(self, now: datetime, keep_minutes: int) -> set[str]:
        """Arrived or cancelled flights that ended long enough ago."""
        out = set()
        for f in self.flights.values():
            if f.status in (ARRIVED, CANCELLED):
                age_min = (now - f.est_arr).total_seconds() / 60
                if age_min > keep_minutes:
                    out.add(f.flight_id)
        return out
