"""Checks on the Flink SQL files that need no Flink: structure, column alignment, topic names."""

import re

import pytest

from tests.conftest import ROOT
from tests.sqlparse import (
    create_table_columns,
    select_list_names,
    split_top_level,
    statements,
    strip_comments,
)

SQL = ROOT / "sql"
SOURCES = SQL / "processing" / "00_sources.sql"
SINKS = {p.stem: p for p in sorted((SQL / "processing" / "sinks").glob("*.sql"))}
DEFAULT_SINK = "paimon-table-location"
PROCESSING = [SOURCES, SQL / "processing" / "10_views.sql", SQL / "processing" / "20_insert.sql"]
ALL_FILES = [SQL / "ingest.sql", *PROCESSING, *SINKS.values()]
ALLOWED_VARS = {
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "S3_ENDPOINT",
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "POLARIS_CLIENT_ID",
    "POLARIS_CLIENT_SECRET",
}
SINK_TABLES = {"weather_latest", "forecast_latest", "flight_state", "connection_risk", "flight_impact"}
KNOWN_START = ("SET", "CREATE", "INSERT", "EXECUTE")


def create_tables(text):
    return {
        re.search(r"CREATE (?:TEMPORARY )?TABLE (?:IF NOT EXISTS )?([\w.]+)", s).group(1): s
        for s in statements(text)
        if re.match(r"CREATE (TEMPORARY )?TABLE", s)
    }


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_every_statement_is_recognisable_and_files_end_cleanly(path):
    text = path.read_text()
    assert strip_comments(text).rstrip().endswith(";"), "missing final semicolon"
    for stmt in statements(text):
        assert stmt.split()[0].upper() in KNOWN_START, stmt[:60]
        assert stmt.count("(") == stmt.count(")"), f"unbalanced parentheses in: {stmt[:60]}"
        assert stmt.count("'") % 2 == 0, f"unbalanced quotes in: {stmt[:60]}"


@pytest.mark.parametrize("path", ALL_FILES, ids=lambda p: p.name)
def test_only_known_placeholders_are_used(path):
    used = set(re.findall(r"\$\{(\w+)\}", strip_comments(path.read_text())))
    assert used <= ALLOWED_VARS, f"unknown placeholders: {used - ALLOWED_VARS}"


def test_run_script_substitutes_exactly_the_allowed_variables():
    script = (ROOT / "docker/flink/run-sql.sh").read_text()
    listed = set(re.findall(r"\$\{(\w+)\}", re.search(r"envsubst '([^']*)'", script).group(1)))
    assert listed == ALLOWED_VARS


def test_kafka_topics_used_by_sql_are_created_by_compose():
    compose = (ROOT / "compose.yaml").read_text()
    created = set(re.search(r"for t in ([^;]*?); do", compose).group(1).split())
    used = set()
    for path in ALL_FILES:
        used |= set(re.findall(r"'topic' = '([^']+)'", path.read_text()))
    assert used == created


def test_kafka_ingest_tables_mirror_their_postgres_sources():
    tables = create_tables((SQL / "ingest.sql").read_text())
    for name in ("flights", "bookings", "booking_segments"):
        assert create_table_columns(tables[f"pg_{name}"]) == create_table_columns(
            tables[f"kafka_{name}"]
        )
    inserts = [s for s in statements((SQL / "ingest.sql").read_text()) if "INSERT INTO" in s]
    assert len(inserts) == 1 and inserts[0].count("INSERT INTO") == 3


def test_ingest_columns_match_the_postgres_schema():
    init = {
        re.match(r"CREATE TABLE (\w+)", st).group(1): st
        for st in statements((ROOT / "docker/postgres/init.sql").read_text())
        if st.startswith("CREATE TABLE")
    }
    tables = create_tables((SQL / "ingest.sql").read_text())
    for name in ("flights", "bookings", "booking_segments"):
        assert create_table_columns(tables[f"pg_{name}"]) == create_table_columns(init[name]), name


def source_names():
    """Tables and views declared by 00_sources.sql: what 10_views.sql is allowed to read."""
    text = SOURCES.read_text()
    return set(create_tables(text)) | set(re.findall(r"CREATE TEMPORARY VIEW (\w+)", text))


def test_there_are_exactly_the_three_documented_sinks():
    assert set(SINKS) == {"paimon-table-location", "paimon-polaris", "iceberg-polaris"}


@pytest.mark.parametrize("sink", SINKS)
def test_every_insert_selects_the_sink_columns_in_order(sink):
    tables = create_tables(SINKS[sink].read_text())
    assert set(tables) == {f"lake.streamhouse.{n}" for n in SINK_TABLES}
    inserts = re.findall(
        r"INSERT INTO ([\w.]+)\s+(SELECT .*?);", (SQL / "processing/20_insert.sql").read_text(), re.S
    )
    assert {t for t, _ in inserts} == set(tables)
    for target, select in inserts:
        assert select_list_names(select) == create_table_columns(tables[target]), target


def column_definitions(statement: str) -> list[str]:
    """Column definitions (name, type, primary key) with comments and whitespace removed."""
    body = strip_comments(statement)
    start = body.index("(")
    depth = 0
    for i in range(start, len(body)):
        depth += body[i] == "("
        depth -= body[i] == ")"
        if depth == 0:
            return [" ".join(p.split()) for p in split_top_level(body[start + 1 : i])]
    raise AssertionError("unbalanced")


def test_all_sinks_have_the_same_columns_types_and_keys():
    reference = {
        n: column_definitions(st)
        for n, st in create_tables(SINKS[DEFAULT_SINK].read_text()).items()
    }
    for sink, path in SINKS.items():
        got = {n: column_definitions(st) for n, st in create_tables(path.read_text()).items()}
        assert got == reference, sink


@pytest.mark.parametrize("sink", SINKS)
def test_every_sink_defines_catalog_lake_and_the_database(sink):
    text = strip_comments(SINKS[sink].read_text())
    assert re.search(r"CREATE CATALOG lake WITH", text)
    assert "CREATE DATABASE IF NOT EXISTS lake.streamhouse;" in text


def test_default_sink_is_the_verified_paimon_table_location_path():
    compose = (ROOT / "compose.yaml").read_text()
    assert "${FWS_SINK:-paimon-table-location}" in compose
    assert DEFAULT_SINK in SINKS


def test_insert_sources_are_views_that_exist():
    views = set(
        re.findall(r"CREATE TEMPORARY VIEW (\w+)", (SQL / "processing/10_views.sql").read_text())
    )
    for _, source in re.findall(
        r"INSERT INTO ([\w.]+)\s+SELECT .*?FROM (\w+);",
        (SQL / "processing/20_insert.sql").read_text(),
        re.S,
    ):
        assert source in views | source_names()


def test_views_only_read_the_declared_source_tables_or_other_views():
    views_sql = (SQL / "processing/10_views.sql").read_text()
    views = set(re.findall(r"CREATE TEMPORARY VIEW (\w+)", views_sql))
    referenced = set(re.findall(r"\b(?:FROM|JOIN)\s+(\w+)", strip_comments(views_sql)))
    assert referenced <= source_names() | views, referenced - source_names() - views
    assert not any(n.startswith(("paimon", "lake")) for n in referenced)
    assert "forecast_periods" in referenced  # the one view that tests supply as fixture data


def test_paimon_sinks_with_table_location_publish_iceberg_metadata_with_compaction():
    # Without these two options an Iceberg reader would see an empty or stale table.
    for name, stmt in create_tables(SINKS["paimon-table-location"].read_text()).items():
        assert "'metadata.iceberg.storage' = 'table-location'" in stmt, name
        assert "'full-compaction.delta-commits' = '1'" in stmt, name


def test_paimon_polaris_sink_publishes_to_the_rest_catalog():
    text = SINKS["paimon-polaris"].read_text()
    for name, stmt in create_tables(text).items():
        for option in (
            "'metadata.iceberg.storage' = 'rest-catalog'",
            "'metadata.iceberg.rest.uri' = 'http://polaris:8181/api/catalog'",
            "'metadata.iceberg.rest.warehouse' = 'fws_paimon'",
            "'full-compaction.delta-commits' = '1'",
        ):
            assert option in stmt, (name, option)
        assert "table-location" not in stmt


def test_iceberg_polaris_sink_is_native_iceberg_v2_upsert():
    text = strip_comments(SINKS["iceberg-polaris"].read_text())
    assert "'type' = 'iceberg'" in text and "'warehouse' = 'fws_iceberg'" in text
    for name, stmt in create_tables(text).items():
        assert "'format-version' = '2'" in stmt, name
        assert "'write.upsert.enabled' = 'true'" in stmt, name
        assert "paimon" not in stmt.lower()


@pytest.mark.parametrize("sink", SINKS)
def test_lakehouse_columns_use_iceberg_compatible_types(sink):
    # TIMESTAMP_LTZ needs precision 3-6 for Iceberg metadata (Paimon docs, "Data Types").
    for name, stmt in create_tables(SINKS[sink].read_text()).items():
        for precision in re.findall(r"TIMESTAMP(?:_LTZ)?\((\d)\)", stmt):
            assert 3 <= int(precision) <= 6, name
        assert "TIME(" not in stmt.replace("TIMESTAMP", "")


def test_weather_and_forecast_topics_are_declared_once_each():
    topics = re.findall(r"'topic' = '([^']+)'", SOURCES.read_text())
    assert sorted(topics) == [
        "ops.booking_segments",
        "ops.bookings",
        "ops.flights",
        "weather.forecasts",
        "weather.observations",
    ]
