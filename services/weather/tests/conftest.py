import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[3]
SAMPLE = ROOT / "data" / "sample"


@pytest.fixture(scope="session")
def recorded() -> list[dict]:
    return json.loads((SAMPLE / "metar_recorded.json").read_text())


@pytest.fixture(scope="session")
def scenario_path() -> Path:
    return SAMPLE / "metar_scenario.jsonl"


@pytest.fixture(scope="session")
def recorded_taf() -> list[dict]:
    return json.loads((SAMPLE / "taf_recorded.json").read_text())


@pytest.fixture(scope="session")
def taf_scenario_path() -> Path:
    return SAMPLE / "taf_scenario.json"
