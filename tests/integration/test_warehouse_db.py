"""Озеро → DuckDB raw на настоящих Postgres и MinIO.

Запуски — через run_load на одноразовой копии с источником test_*;
хранилище — временный файл DuckDB.
"""

from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import psycopg
import pytest
from pyarrow import fs

from ingestion import checksum, runner
from ingestion.config import load_settings
from ingestion.errors import VerificationError
from ingestion.lake import open_lake
from ingestion.models import Checksum, TableSpec
from ingestion.warehouse import load_raw, raw_table

pytestmark = pytest.mark.integration


@pytest.fixture
def duck(tmp_path: Path) -> Iterator[duckdb.DuckDBPyConnection]:
    with duckdb.connect(str(tmp_path / "test.duckdb")) as con:
        yield con


def load(con: duckdb.DuckDBPyConnection, meta: psycopg.Connection, specs: list[TableSpec]) -> Any:
    settings = load_settings()
    return load_raw(con, meta, open_lake(settings.lake), settings.lake.bucket, specs)


def test_committed_files_land_with_metacolumns_and_exact_money(
    admin_conn: psycopg.Connection,
    loader_conn: psycopg.Connection,
    duck: duckdb.DuckDBPyConnection,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
) -> None:
    run_id = runner.run_load(
        load_settings(), specs, key_prefix=key_prefix, load_date=date(2022, 1, 1)
    )
    result = load(duck, loader_conn, specs)

    trans = raw_table(specs[1])
    assert {k.split("__")[1]: (v.files, v.rows) for k, v in result.tables.items()} == {
        "district": (1, 1),
        "trans": (2, 3),
    }
    rows = duck.execute(f"select count(*), sum(amount), sum(balance) from {trans}").fetchone()
    assert rows == (3, Decimal("9999999999.99"), Decimal("12.59"))  # как в Postgres

    meta_rows = duck.execute(
        f"select distinct _run_id::varchar, _loaded_at, _source_file like ? from {trans}",
        [f"{key_prefix}%"],
    ).fetchall()
    committed_at = admin_conn.execute(
        "select finished_at from meta.ingestion_run where run_id = %s", (run_id,)
    ).fetchone()
    assert committed_at is not None
    assert meta_rows == [(str(run_id), committed_at[0], True)]


def test_second_load_is_idempotent_and_new_runs_are_appended(
    loader_conn: psycopg.Connection,
    duck: duckdb.DuckDBPyConnection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
) -> None:
    settings = load_settings()
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 1))
    load(duck, loader_conn, trans_only)
    again = load(duck, loader_conn, trans_only)
    assert (again.tables, again.skipped_files) == ({}, 2)

    # Следующий инкремент перечитывает lookback — в raw дубль ключа с
    # другим _source_file: сырой слой хранит историю, дедупликация — staging.
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 2))
    load(duck, loader_conn, trans_only)
    rows, keys, files = duck.execute(
        f"select count(*), count(distinct trans_id), count(distinct _source_file) "
        f"from {raw_table(trans_only[0])}"
    ).fetchone() or (None, None, None)
    # Второе окно 30.12–01.01: строки 3 и 4 — одна часть при chunk_size=2.
    assert (rows, keys, files) == (5, 4, 3)


def test_files_of_failed_runs_never_reach_the_warehouse(
    loader_conn: psycopg.Connection,
    duck: duckdb.DuckDBPyConnection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = checksum.lake_checksum

    def wrong(table: Any, spec: TableSpec) -> Checksum:
        honest = real(table, spec)
        return honest.model_copy(update={"row_count": honest.row_count + 1})

    monkeypatch.setattr("ingestion.runner.lake_checksum", wrong)
    with pytest.raises(VerificationError):
        runner.run_load(
            load_settings(), trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 1)
        )

    result = load(duck, loader_conn, trans_only)
    assert result.tables == {}
    assert duck.execute(f"select count(*) from {raw_table(trans_only[0])}").fetchone() == (0,)


def test_tampered_file_is_rejected_and_nothing_is_inserted(
    loader_conn: psycopg.Connection,
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    duck: duckdb.DuckDBPyConnection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
) -> None:
    run_id = runner.run_load(
        load_settings(), trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 1)
    )
    key = admin_conn.execute(
        "select object_key from meta.ingestion_file where run_id = %s order by 1 desc limit 1",
        (run_id,),
    ).fetchone()
    assert key is not None
    with admin_lake.open_input_stream(f"raw/{key[0]}") as src:
        original = src.read()
    # Байты испорчены после фиксации: хранилище обязано это заметить.
    with admin_lake.open_output_stream(f"raw/{key[0]}") as out:
        out.write(original[:-1] + bytes([original[-1] ^ 0xFF]))

    with pytest.raises(VerificationError, match="sha256"):
        load(duck, loader_conn, trans_only)
    loaded = duck.execute(
        "select count(*) from raw._loaded_files where object_key = ?", [key[0]]
    ).fetchone()
    assert loaded == (0,)
