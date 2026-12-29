"""Схема слоя raw в DuckDB. Без Postgres и MinIO — DuckDB в памяти."""

import duckdb

from ingestion.registry import load_registry
from ingestion.warehouse import ensure_tables, raw_table


def test_raw_tables_mirror_registry_types_and_add_metacolumns() -> None:
    con = duckdb.connect(":memory:")
    specs = list(load_registry())
    ensure_tables(con, specs)
    ensure_tables(con, specs)  # повторно — без ошибок: create if not exists

    rows = con.execute(
        "select column_name, data_type, is_nullable from information_schema.columns "
        "where table_schema = 'raw' and table_name = 'berka__trans' order by ordinal_position"
    ).fetchall()
    assert rows[:6] == [
        ("trans_id", "INTEGER", "NO"),
        ("account_id", "INTEGER", "NO"),
        ("date", "DATE", "NO"),
        ("type", "VARCHAR", "NO"),
        ("operation", "VARCHAR", "YES"),
        ("amount", "DECIMAL(12,2)", "NO"),
    ]
    assert rows[-3:] == [
        ("_loaded_at", "TIMESTAMP WITH TIME ZONE", "NO"),
        ("_source_file", "VARCHAR", "NO"),
        ("_run_id", "UUID", "NO"),
    ]
    rate = con.execute(
        "select data_type from information_schema.columns "
        "where table_name = 'nbu__exchange_rates' and column_name = 'rate'"
    ).fetchone()
    assert rate == ("DECIMAL(18,8)",)


def test_raw_table_name_follows_staging_naming() -> None:
    trans = next(s for s in load_registry() if s.table == "trans")
    assert raw_table(trans) == 'raw."berka__trans"'
