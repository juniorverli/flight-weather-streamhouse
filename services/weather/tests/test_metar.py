import pytest
from streamhouse_weather.metar import (
    MetarError,
    ceiling_ft,
    flight_category,
    parse_record,
    parse_records,
    visibility_to_meters,
)


@pytest.mark.parametrize(
    ("raw", "meters"),
    [
        ("6+", 9999),
        ("10+", 9999),
        (10, 9999),
        (6, 9656),
        (0.25, 402),
        ("1 1/2", 2414),
        ("1/2", 805),
        (0, 0),
        (None, None),
        ("", None),
    ],
)
def test_visibility_to_meters(raw, meters):
    assert visibility_to_meters(raw) == meters


def test_visibility_garbage_is_an_error():
    with pytest.raises(MetarError):
        visibility_to_meters("far")


def test_ceiling_is_the_lowest_broken_or_overcast_layer():
    clouds = [
        {"cover": "FEW", "base": 800},
        {"cover": "BKN", "base": 2600},
        {"cover": "OVC", "base": 1900},
    ]
    assert ceiling_ft(clouds) == 1900


@pytest.mark.parametrize(
    "clouds", [None, [], [{"cover": "FEW", "base": 1000}, {"cover": "SCT", "base": 2000}]]
)
def test_no_ceiling_without_broken_or_overcast(clouds):
    assert ceiling_ft(clouds) is None


def test_vertical_visibility_counts_as_ceiling():
    assert ceiling_ft([{"cover": "OVX", "base": 100}]) == 100


@pytest.mark.parametrize(
    ("vis_m", "ceiling", "category"),
    [
        (9999, None, "VFR"),
        (9999, 3500, "VFR"),
        (9999, 3000, "MVFR"),
        (8000, 5000, "MVFR"),
        (4000, 5000, "IFR"),
        (9999, 999, "IFR"),
        (9999, 499, "LIFR"),
        (1500, None, "LIFR"),
        (1700, None, "IFR"),
        (None, None, "VFR"),
    ],
)
def test_flight_category(vis_m, ceiling, category):
    assert flight_category(vis_m, ceiling) == category


def test_every_recorded_record_parses(recorded):
    observations, problems = parse_records(recorded)
    assert problems == []
    assert {o.icao for o in observations} == {
        "EGLL", "EHAM", "EDDF", "LFPG", "LEMD", "LSZH", "EKCH", "LIRF"
    }  # fmt: skip
    assert all(o.obs_time.tzinfo is not None for o in observations)


def test_parse_record_fields_for_frankfurt(recorded):
    frankfurt = next(r for r in recorded if r["icaoId"] == "EDDF")
    obs = parse_record(frankfurt)
    assert obs.iata == "FRA"
    assert obs.visibility_m == 9999  # "6+"
    assert obs.wind_kt == 10 and obs.gust_kt is None
    assert obs.ceiling_ft == 2600
    assert obs.wx == "-SHRA"
    assert obs.flight_category == "MVFR"
    assert obs.raw_metar.startswith("METAR EDDF")


def test_variable_wind_direction_becomes_none():
    obs = parse_record({"icaoId": "EGLL", "obsTime": 1797002400, "wdir": "VRB", "wspd": 3})
    assert obs.wind_dir is None and obs.wind_kt == 3


def test_missing_optional_fields_default_sensibly():
    obs = parse_record({"icaoId": "EGLL", "reportTime": "2026-12-11T15:20:00.000Z"})
    assert (obs.wind_kt, obs.gust_kt, obs.ceiling_ft, obs.wx) == (0, None, None, "")
    assert obs.visibility_m is None
    assert obs.obs_time.isoformat() == "2026-12-11T15:20:00+00:00"


def test_unknown_station_and_missing_time_are_rejected():
    with pytest.raises(MetarError):
        parse_record({"icaoId": "KJFK", "obsTime": 1})
    with pytest.raises(MetarError):
        parse_record({"icaoId": "EGLL"})
    with pytest.raises(MetarError):
        parse_record({"obsTime": 1})


def test_one_bad_record_does_not_hide_the_others(recorded):
    records = [*recorded, {"icaoId": "EGLL"}, {"icaoId": "KJFK", "obsTime": 1}]
    observations, problems = parse_records(records)
    assert len(observations) == 8
    assert len(problems) == 2
