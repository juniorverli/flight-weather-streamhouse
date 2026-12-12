"""Domain objects and the fixed airport set. Pure data, no I/O."""

from __future__ import annotations

import math
from dataclasses import dataclass, field, replace
from datetime import datetime

# Statuses a flight moves through. CANCELLED is terminal.
SCHEDULED, DELAYED, BOARDING, DEPARTED, ARRIVED, CANCELLED = (
    "SCHEDULED",
    "DELAYED",
    "BOARDING",
    "DEPARTED",
    "ARRIVED",
    "CANCELLED",
)
BOARDING_LEAD_MIN = 30
OPEN_STATUSES = (SCHEDULED, DELAYED, BOARDING)  # still on the ground and still flying today


@dataclass(frozen=True)
class Airport:
    iata: str
    icao: str
    name: str
    city: str
    lat: float
    lon: float


# Keep in sync with docker/postgres/init.sql and the weather poller's station list.
AIRPORTS: tuple[Airport, ...] = (
    Airport("LHR", "EGLL", "London Heathrow", "London", 51.4700, -0.4543),
    Airport("AMS", "EHAM", "Amsterdam Schiphol", "Amsterdam", 52.3105, 4.7683),
    Airport("FRA", "EDDF", "Frankfurt am Main", "Frankfurt", 50.0379, 8.5622),
    Airport("CDG", "LFPG", "Paris Charles de Gaulle", "Paris", 49.0097, 2.5479),
    Airport("MAD", "LEMD", "Madrid Barajas", "Madrid", 40.4983, -3.5676),
    Airport("ZRH", "LSZH", "Zurich", "Zurich", 47.4647, 8.5492),
    Airport("CPH", "EKCH", "Copenhagen Kastrup", "Copenhagen", 55.6180, 12.6560),
    Airport("FCO", "LIRF", "Rome Fiumicino", "Rome", 41.8003, 12.2389),
)
AIRPORT_BY_IATA = {a.iata: a for a in AIRPORTS}


def distance_km(a: Airport, b: Airport) -> float:
    """Great-circle distance."""
    p1, p2 = math.radians(a.lat), math.radians(b.lat)
    dphi = p2 - p1
    dlmb = math.radians(b.lon - a.lon)
    h = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dlmb / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


@dataclass
class Flight:
    flight_id: str
    flight_no: str
    origin: str
    destination: str
    sched_dep: datetime
    sched_arr: datetime
    est_dep: datetime
    est_arr: datetime
    status: str = SCHEDULED
    gate: str | None = None

    @property
    def delay_min(self) -> int:
        return int((self.est_dep - self.sched_dep).total_seconds() // 60)


@dataclass
class Booking:
    booking_id: str
    passenger_id: str
    passenger_name: str
    loyalty_tier: str
    flight_ids: list[str] = field(default_factory=list)  # ordered; index + 1 = segment_no


# ---- changes: what the simulator wants to write ---------------------------------------------


@dataclass(frozen=True)
class NewFlight:
    flight: Flight


@dataclass(frozen=True)
class NewBooking:
    booking: Booking


@dataclass(frozen=True)
class UpdateFlight:
    flight_id: str
    fields: dict[str, object]


Change = NewFlight | NewBooking | UpdateFlight


def apply_to_flight(flight: Flight, fields: dict[str, object]) -> Flight:
    return replace(flight, **fields)
