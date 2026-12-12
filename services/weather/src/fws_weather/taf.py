"""Parse one TAF (terminal aerodrome forecast) from the aviationweather.gov JSON API and classify it.

A TAF record has an issue time, a validity window (usually 24 to 30 hours) and a list of forecast
groups. The first group is the prevailing forecast ("base"); later groups are changes: FM (from
this time on), BECMG (becoming, a gradual change that then persists), TEMPO (temporary
fluctuations) and PROB (a probability of 30 or 40 percent). Each group arrives with `timeFrom`
and `timeTo` as epoch seconds.

Quirks handled here:
- A change group only states what changes. Missing wind, visibility or weather means "no hazard
  stated by this group"; the prevailing group, which overlaps it, is classified on its own.
- `visib` can be a number, a string such as "6+", or an empty string.
- `wdir` can be "VRB".

Risk of a period uses the same rules as observations (risk.py), with one addition: TEMPO and PROB
groups are transient or uncertain, so their risk is capped at MODERATE. A SEVERE forecast level
therefore always comes from a prevailing, FM or BECMG group.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from . import risk
from .metar import MetarError, ceiling_ft, visibility_to_meters
from .stations import ICAO_TO_IATA

TRANSIENT_CHANGES = {"TEMPO", "PROB"}


@dataclass(frozen=True)
class ForecastPeriod:
    valid_from: datetime  # UTC
    valid_to: datetime  # UTC
    change: str  # BASE | FM | BECMG | TEMPO | PROB
    probability: int | None
    visibility_m: int | None
    wind_kt: int
    gust_kt: int | None
    ceiling_ft: int | None
    wx: str

    @property
    def transient(self) -> bool:
        return self.change in TRANSIENT_CHANGES or self.probability is not None


@dataclass(frozen=True)
class Forecast:
    iata: str
    icao: str
    issue_time: datetime  # UTC
    valid_from: datetime
    valid_to: datetime
    raw_taf: str
    periods: tuple[ForecastPeriod, ...]


def _epoch(value: object, what: str) -> datetime:
    if value is None:
        raise MetarError(f"missing {what}")
    return datetime.fromtimestamp(int(value), tz=UTC)  # type: ignore[arg-type]


def parse_period(group: dict) -> ForecastPeriod:
    change = group.get("fcstChange") or "BASE"
    probability = group.get("probability")
    return ForecastPeriod(
        valid_from=_epoch(group.get("timeFrom"), "timeFrom"),
        valid_to=_epoch(group.get("timeTo"), "timeTo"),
        change=str(change),
        probability=int(probability) if probability is not None else None,
        visibility_m=visibility_to_meters(group.get("visib")),
        wind_kt=int(group.get("wspd") or 0),
        gust_kt=int(group["wgst"]) if group.get("wgst") is not None else None,
        ceiling_ft=ceiling_ft(group.get("clouds")),
        wx=str(group.get("wxString") or "").strip(),
    )


def parse_record(record: dict) -> Forecast:
    """One element of the API's JSON array. Raises MetarError for unusable records."""
    icao = record.get("icaoId")
    if not icao:
        raise MetarError("record has no icaoId")
    iata = ICAO_TO_IATA.get(icao)
    if iata is None:
        raise MetarError(f"{icao} is not one of the configured stations")
    issue = record.get("issueTime")
    if not issue:
        raise MetarError("record has no issueTime")
    periods = tuple(parse_period(g) for g in record.get("fcsts") or [])
    if not periods:
        raise MetarError("record has no forecast groups")
    return Forecast(
        iata=iata,
        icao=icao,
        issue_time=datetime.fromisoformat(str(issue).replace("Z", "+00:00")).astimezone(UTC),
        valid_from=_epoch(record.get("validTimeFrom"), "validTimeFrom"),
        valid_to=_epoch(record.get("validTimeTo"), "validTimeTo"),
        raw_taf=str(record.get("rawTAF") or ""),
        periods=periods,
    )


def parse_records(records: list[dict]) -> tuple[list[Forecast], list[str]]:
    """Parse a whole response. Bad records are reported, not fatal."""
    forecasts, problems = [], []
    for record in records:
        try:
            forecasts.append(parse_record(record))
        except (MetarError, ValueError, TypeError, KeyError) as exc:
            problems.append(f"{record.get('icaoId', '?')}: {exc}")
    return forecasts, problems


def classify_period(period: ForecastPeriod) -> tuple[str, list[str]]:
    """(risk, hazard codes) of one forecast group; transient groups are capped at MODERATE."""
    level, codes = risk.classify(period)
    if period.transient:
        level = risk.cap(level, risk.MODERATE)
    return level, codes


def classify(forecast: Forecast) -> tuple[str, list[str]]:
    """Worst risk over the whole validity window, with the hazards of the periods that reach it."""
    results = [classify_period(p) for p in forecast.periods]
    worst = max((level for level, _ in results), key=risk.rank, default=risk.NONE)
    codes: list[str] = []
    for level, found in results:
        if level == worst and worst != risk.NONE:
            codes += [c for c in found if c not in codes]
    return worst, codes


def retime(forecast: Forecast, now: datetime) -> Forecast:
    """For replay: shift every time so that the recorded forecast was issued `now`."""
    delta: timedelta = now - forecast.issue_time

    def shift(p: ForecastPeriod) -> ForecastPeriod:
        return ForecastPeriod(
            p.valid_from + delta,
            p.valid_to + delta,
            p.change,
            p.probability,
            p.visibility_m,
            p.wind_kt,
            p.gust_kt,
            p.ceiling_ft,
            p.wx,
        )

    return Forecast(
        forecast.iata,
        forecast.icao,
        now,
        forecast.valid_from + delta,
        forecast.valid_to + delta,
        forecast.raw_taf,
        tuple(shift(p) for p in forecast.periods),
    )
