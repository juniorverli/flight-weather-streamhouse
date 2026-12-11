import json
from dataclasses import replace
from datetime import UTC, datetime

import pytest
from streamhouse_weather.metar import Observation, parse_records
from streamhouse_weather.risk import MODERATE, NONE, SEVERE, classify, hazards
from streamhouse_weather.sources import load_frames

CALM = Observation(
    iata="FRA", icao="EDDF", obs_time=datetime(2026, 12, 11, 12, tzinfo=UTC), visibility_m=9999,
    wind_dir=270, wind_kt=8, gust_kt=None, ceiling_ft=None, wx="", flight_category="VFR",
    raw_metar="",
)  # fmt: skip


def obs(**changes) -> Observation:
    return replace(CALM, **changes)


def test_calm_weather_is_no_risk():
    assert classify(CALM) == (NONE, [])


@pytest.mark.parametrize(
    ("changes", "risk", "code"),
    [
        (dict(wx="TS"), SEVERE, "THUNDERSTORM"),
        (dict(wx="+TSRA"), SEVERE, "THUNDERSTORM"),
        (dict(wx="-TSRA"), SEVERE, "THUNDERSTORM"),
        (dict(wx="VCTS"), MODERATE, "THUNDERSTORM"),
        (dict(wx="FC"), SEVERE, "FUNNEL_CLOUD"),
        (dict(wx="FZRA"), SEVERE, "FREEZING_PRECIP"),
        (dict(wx="-FZDZ"), SEVERE, "FREEZING_PRECIP"),
        (dict(wx="FZFG"), SEVERE, "FOG"),
        (dict(wx="FG"), MODERATE, "FOG"),
        (dict(wx="VCFG"), NONE, None),
        (dict(wx="GR"), SEVERE, "HAIL"),
        (dict(wx="GS"), MODERATE, "HAIL"),
        (dict(wx="+SN"), SEVERE, "SNOW"),
        (dict(wx="SN"), MODERATE, "SNOW"),
        (dict(wx="-SHSN"), MODERATE, "SNOW"),
        (dict(wx="+RA"), MODERATE, "HEAVY_RAIN"),
        (dict(wx="RA"), NONE, None),
        (dict(wx="-SHRA BR"), NONE, None),
        (dict(wx="VCSH"), NONE, None),
    ],
)
def test_present_weather(changes, risk, code):
    result, codes = classify(obs(**changes))
    assert result == risk
    if code:
        assert code in codes


@pytest.mark.parametrize(
    ("vis", "risk"), [(9999, NONE), (1500, NONE), (1499, MODERATE), (800, MODERATE),
                      (799, SEVERE), (0, SEVERE), (None, NONE)]
)  # fmt: skip
def test_visibility_thresholds(vis, risk):
    assert classify(obs(visibility_m=vis))[0] == risk


@pytest.mark.parametrize(
    ("ceiling", "risk"), [(None, NONE), (500, NONE), (499, MODERATE), (200, MODERATE),
                          (199, SEVERE), (100, SEVERE)]
)  # fmt: skip
def test_ceiling_thresholds(ceiling, risk):
    assert classify(obs(ceiling_ft=ceiling))[0] == risk


@pytest.mark.parametrize(
    ("wind", "gust", "risk"),
    [(24, None, NONE), (25, None, MODERATE), (34, None, MODERATE), (35, None, SEVERE),
     (10, 29, NONE), (10, 30, MODERATE), (10, 39, MODERATE), (10, 40, SEVERE)],
)  # fmt: skip
def test_wind_thresholds(wind, gust, risk):
    assert classify(obs(wind_kt=wind, gust_kt=gust))[0] == risk


def test_overall_risk_is_the_worst_hazard_and_codes_are_worst_first():
    risk, codes = classify(obs(wx="TS", visibility_m=1200, wind_kt=26))
    assert risk == SEVERE
    assert codes[0] == "THUNDERSTORM"
    assert set(codes) == {"THUNDERSTORM", "LOW_VISIBILITY", "STRONG_WIND"}


def test_a_hazard_is_reported_once_at_its_highest_level():
    levels = dict(hazards(obs(wx="VCTS TS")))
    assert levels == {"THUNDERSTORM": SEVERE}


def test_recorded_calm_day_is_no_risk(recorded):
    observations, _ = parse_records(recorded)
    assert {classify(o)[0] for o in observations} == {NONE}


def test_scenario_storm_peaks_where_the_scenario_says(scenario_path):
    frames = load_frames(scenario_path)
    storm = {o.iata: classify(o) for o in parse_records(frames[3])[0]}
    assert storm["FRA"][0] == SEVERE and "THUNDERSTORM" in storm["FRA"][1]
    assert storm["LHR"][0] == SEVERE and "LOW_VISIBILITY" in storm["LHR"][1]
    assert storm["AMS"][0] == MODERATE
    assert storm["MAD"][0] == NONE


def test_scenario_is_marked_synthetic(scenario_path):
    for frame in load_frames(scenario_path):
        for record in frame:
            assert record["synthetic"] is True
            assert json.dumps(record)  # serialisable
