import pytest

from tests.flink_sql.runner import container_runtime


def pytest_collection_modifyitems(items):
    if container_runtime():
        return
    skip = pytest.mark.skip(reason="needs docker or podman (or SKIP_FLINK_TESTS is set)")
    for item in items:
        if "flink" in item.keywords:
            item.add_marker(skip)
