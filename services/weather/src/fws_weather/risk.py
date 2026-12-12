"""Weather risk classification for one observation.

These thresholds are illustrative: they are meant to make delays plausible in a demo, not to
reproduce any airport's operating minima. Each hazard has a level; the observation's risk is the
highest level present.

| Hazard               | MODERATE                         | SEVERE                         |
|----------------------|----------------------------------|--------------------------------|
| THUNDERSTORM         | VCTS (in the vicinity)           | TS at the airport              |
| FUNNEL_CLOUD         |                                  | FC                             |
| FREEZING_PRECIP      |                                  | FZRA, FZDZ                     |
| HAIL                 | GS (small hail)                  | GR                             |
| SNOW                 | SN, SG, PL                       | +SN                            |
| HEAVY_RAIN           | +RA                              |                                |
| FOG                  | FG                               | FZFG                           |
| LOW_VISIBILITY       | below 1500 m                     | below 800 m                    |
| LOW_CEILING          | broken/overcast below 500 ft     | below 200 ft                   |
| STRONG_WIND          | 25 kt or more                    | 35 kt or more                  |
| STRONG_GUSTS         | 30 kt or more                    | 40 kt or more                  |
"""

from __future__ import annotations

from typing import Protocol

NONE, MODERATE, SEVERE = "NONE", "MODERATE", "SEVERE"
_RANK = {NONE: 0, MODERATE: 1, SEVERE: 2}


class Conditions(Protocol):
    """What the rules read. Both a METAR `Observation` and a TAF `ForecastPeriod` provide it."""

    wx: str
    visibility_m: int | None
    ceiling_ft: int | None
    wind_kt: int
    gust_kt: int | None


def _tokens(wx: str) -> list[str]:
    return [t for t in wx.split() if t]


def _strip(token: str) -> tuple[str, str]:
    """Split intensity from the weather groups: '+SN' -> ('+', 'SN'), 'VCTS' -> ('VC', 'TS')."""
    if token[0] in "+-":
        return token[0], token[1:]
    if token.startswith("VC"):
        return "VC", token[2:]
    return "", token


def hazards(obs: Conditions) -> list[tuple[str, str]]:
    """(hazard code, level) for everything that applies to this observation."""
    found: dict[str, str] = {}

    def add(code: str, level: str) -> None:
        if _RANK[level] > _RANK[found.get(code, NONE)]:
            found[code] = level

    for token in _tokens(obs.wx):
        prefix, groups = _strip(token)
        if "TS" in groups:
            add("THUNDERSTORM", MODERATE if prefix == "VC" else SEVERE)
        if "FC" in groups:
            add("FUNNEL_CLOUD", SEVERE)
        if "FZRA" in groups or "FZDZ" in groups:
            add("FREEZING_PRECIP", SEVERE)
        if "FZFG" in groups:
            add("FOG", SEVERE)
        elif "FG" in groups and prefix != "VC":
            add("FOG", MODERATE)
        if "GR" in groups:
            add("HAIL", SEVERE)
        elif "GS" in groups:
            add("HAIL", MODERATE)
        if "SN" in groups:
            add("SNOW", SEVERE if prefix == "+" else MODERATE)
        elif "SG" in groups or "PL" in groups:
            add("SNOW", MODERATE)
        if "RA" in groups and prefix == "+" and "TS" not in groups:
            add("HEAVY_RAIN", MODERATE)

    if obs.visibility_m is not None:
        if obs.visibility_m < 800:
            add("LOW_VISIBILITY", SEVERE)
        elif obs.visibility_m < 1500:
            add("LOW_VISIBILITY", MODERATE)
    if obs.ceiling_ft is not None:
        if obs.ceiling_ft < 200:
            add("LOW_CEILING", SEVERE)
        elif obs.ceiling_ft < 500:
            add("LOW_CEILING", MODERATE)
    if obs.wind_kt >= 35:
        add("STRONG_WIND", SEVERE)
    elif obs.wind_kt >= 25:
        add("STRONG_WIND", MODERATE)
    if obs.gust_kt is not None:
        if obs.gust_kt >= 40:
            add("STRONG_GUSTS", SEVERE)
        elif obs.gust_kt >= 30:
            add("STRONG_GUSTS", MODERATE)
    return sorted(found.items(), key=lambda kv: (-_RANK[kv[1]], kv[0]))


def classify(obs: Conditions) -> tuple[str, list[str]]:
    """(overall risk, hazard codes ordered worst first)."""
    items = hazards(obs)
    if not items:
        return NONE, []
    return items[0][1], [code for code, _ in items]


def rank(level: str) -> int:
    return _RANK[level]


def cap(level: str, ceiling: str) -> str:
    """The lower of two risk levels."""
    return level if _RANK[level] <= _RANK[ceiling] else ceiling
