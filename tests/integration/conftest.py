import os

import pytest


def pytest_collection_modifyitems(items):
    if os.environ.get("FWS_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="integration test: set FWS_INTEGRATION=1 (starts the compose stack)")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)
