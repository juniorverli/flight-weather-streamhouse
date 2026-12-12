"""Parse one observation from the aviationweather.gov JSON API into a plain dataclass.

The API already splits a METAR into fields; this module normalises its quirks:
visibility arrives as a number or a string such as "6+" (statute miles, "+" meaning
"or more"), wind direction can be "VRB", gusts and weather can be absent, and cloud layers
come as a list.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime

from .stations import ICAO_TO_IATA

METERS_PER_STATUTE_MILE = 1609.344
MAX_REPORTED_VISIBILITY_M = 9999  # METAR convention for "10 km or more"
CEILING_COVERS = {"BKN", "OVC", "OVX", "VV"}  # layers that count as a ceiling


class MetarError(ValueError):
    """The record cannot be turned into an observation."""


@dataclass(frozen=True)
class Observation:
    iata: str
    icao: str
    obs_time: datetime  # UTC
    visibility_m: int | None
    wind_dir: int | None  # degrees, None if variable or calm
    wind_kt: int
    gust_kt: int | None
    ceiling_ft: int | None
    wx: str  # present-weather groups, space separated, e.g. "-SHRA BR"
    flight_category: str  # VFR | MVFR | IFR | LIFR
    raw_metar: str


def visibility_to_meters(value: object) -> int | None:
    """ "6+" -> 9999, 0.25 -> 402, "1 1/2" -> 2414, None -> None."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        miles = float(value)
        plus = False
    else:
        text = str(value).strip()
        plus = text.endswith("+")
        text = text.rstrip("+").strip()
        try:
            miles = _parse_miles(text)
        except ValueError as exc:
            raise MetarError(f"unreadable visibility {value!r}") from exc
    meters = int(round(miles * METERS_PER_STATUTE_MILE))
    if plus or meters >= MAX_REPORTED_VISIBILITY_M:
        return MAX_REPORTED_VISIBILITY_M
    return meters


def _parse_miles(text: str) -> float:
    total = 0.0
    for part in text.split():
        if "/" in part:
            num, den = part.split("/")
            total += float(num) / float(den)
        else:
            total += float(part)
    return total


def ceiling_ft(clouds: object) -> int | None:
    """Base of the lowest broken/overcast layer (or vertical visibility), in feet."""
    bases = [
        int(layer["base"])
        for layer in clouds or []
        if layer.get("cover") in CEILING_COVERS and layer.get("base") is not None
    ]
    return min(bases) if bases else None


def flight_category(visibility_m: int | None, ceiling: int | None) -> str:
    """FAA flight category from visibility (converted to statute miles) and ceiling."""
    miles = visibility_m / METERS_PER_STATUTE_MILE if visibility_m is not None else None
    if (miles is not None and miles < 1) or (ceiling is not None and ceiling < 500):
        return "LIFR"
    if (miles is not None and miles < 3) or (ceiling is not None and ceiling < 1000):
        return "IFR"
    if (miles is not None and miles <= 5) or (ceiling is not None and ceiling <= 3000):
        return "MVFR"
    return "VFR"


def _observation_time(record: dict) -> datetime:
    if record.get("obsTime") is not None:
        return datetime.fromtimestamp(int(record["obsTime"]), tz=UTC)
    if record.get("reportTime"):
        return datetime.fromisoformat(str(record["reportTime"]).replace("Z", "+00:00")).astimezone(
            UTC
        )
    raise MetarError("record has neither obsTime nor reportTime")


def parse_record(record: dict) -> Observation:
    """One element of the API's JSON array. Raises MetarError for unusable records."""
    icao = record.get("icaoId")
    if not icao:
        raise MetarError("record has no icaoId")
    iata = ICAO_TO_IATA.get(icao)
    if iata is None:
        raise MetarError(f"{icao} is not one of the configured stations")
    wdir = record.get("wdir")
    visibility = visibility_to_meters(record.get("visib"))
    ceiling = ceiling_ft(record.get("clouds"))
    return Observation(
        iata=iata,
        icao=icao,
        obs_time=_observation_time(record),
        visibility_m=visibility,
        wind_dir=wdir if isinstance(wdir, int) else None,
        wind_kt=int(record.get("wspd") or 0),
        gust_kt=int(record["wgst"]) if record.get("wgst") is not None else None,
        ceiling_ft=ceiling,
        wx=str(record.get("wxString") or "").strip(),
        flight_category=record.get("fltCat") or flight_category(visibility, ceiling),
        raw_metar=str(record.get("rawOb") or ""),
    )


def parse_records(records: list[dict]) -> tuple[list[Observation], list[str]]:
    """Parse a whole response. Bad records are reported, not fatal."""
    observations, problems = [], []
    for record in records:
        try:
            observations.append(parse_record(record))
        except (MetarError, ValueError, TypeError, KeyError) as exc:
            problems.append(f"{record.get('icaoId', '?')}: {exc}")
    return observations, problems
