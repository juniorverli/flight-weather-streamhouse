"""Checks on the Flink SQL files that need no Flink: structure, column alignment, topic names."""

import re

import pytest

from tests.conftest import ROOT
from tests.sqlparse import create_table_columns, select_list_names, statements, strip_comments

SQL = ROOT / "sql"
PROCESSING = [
    SQL / "processing" / n for n in ("00_sources_sinks.sql", "10_views.sql", "20_insert.sql")
]
ALL_FILES = [SQL / "ingest.sql", *PROCESSING]
ALLOWED_VARS = {
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "S3_ENDPOINT",
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
}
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


def test_every_insert_selects_the_sink_columns_in_order():
    sinks = create_tables((SQL / "processing/00_sources_sinks.sql").read_text())
    insert_sql = (SQL / "processing/20_insert.sql").read_text()
    inserts = re.findall(r"INSERT INTO ([\w.]+)\s+(SELECT .*?);", insert_sql, re.S)
    assert {t for t, _ in inserts} == {n for n in sinks if n.startswith("paimon.")}
    for target, select in inserts:
        assert select_list_names(select) == create_table_columns(sinks[target]), target


def test_insert_sources_are_views_that_exist():
    views = set(
        re.findall(r"CREATE TEMPORARY VIEW (\w+)", (SQL / "processing/10_views.sql").read_text())
    )
    tables = set(create_tables((SQL / "processing/00_sources_sinks.sql").read_text()))
    for _, source in re.findall(
        r"INSERT INTO ([\w.]+)\s+SELECT .*?FROM (\w+);",
        (SQL / "processing/20_insert.sql").read_text(),
        re.S,
    ):
        assert source in views | tables


def test_views_only_read_the_declared_source_tables_or_other_views():
    sources = {
        n
        for n in create_tables((SQL / "processing/00_sources_sinks.sql").read_text())
        if not n.startswith("paimon.")
    }
    views_sql = (SQL / "processing/10_views.sql").read_text()
    views = set(re.findall(r"CREATE TEMPORARY VIEW (\w+)", views_sql))
    referenced = set(re.findall(r"\b(?:FROM|JOIN)\s+(\w+)", strip_comments(views_sql)))
    assert referenced <= sources | views, referenced - sources - views
    assert not any(n.startswith("paimon") for n in referenced)


def test_paimon_tables_publish_iceberg_metadata_with_compaction():
    # Without these two options an Iceberg reader would see an empty or stale table.
    for name, stmt in create_tables((SQL / "processing/00_sources_sinks.sql").read_text()).items():
        if name.startswith("paimon."):
            assert "'metadata.iceberg.storage' = 'table-location'" in stmt, name
            assert "'full-compaction.delta-commits' = '1'" in stmt, name


def test_paimon_columns_use_iceberg_compatible_types():
    # TIMESTAMP_LTZ needs precision 3-6 for Iceberg metadata (Paimon docs, "Data Types").
    for name, stmt in create_tables((SQL / "processing/00_sources_sinks.sql").read_text()).items():
        if name.startswith("paimon."):
            for precision in re.findall(r"TIMESTAMP(?:_LTZ)?\((\d)\)", stmt):
                assert 3 <= int(precision) <= 6, name
            assert "TIME(" not in stmt.replace("TIMESTAMP", "")
