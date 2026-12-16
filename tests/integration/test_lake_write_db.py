"""Сверка источника и озера на настоящих Postgres и MinIO.

Тест 6 спецификации: суммы, посчитанные Postgres, совпадают с
посчитанными по Parquet, прочитанному из MinIO, до копейки.
Строки — только в одноразовой копии trans, объекты — только под
raw/_test_<случайное>.
"""

import uuid
from collections.abc import Callable
from datetime import date
from decimal import Decimal

import psycopg
import pyarrow as pa
import pytest
from psycopg import sql
from pyarrow import fs

from ingestion.checksum import lake_checksum, source_checksum
from ingestion.errors import ConfigError, VerificationError
from ingestion.extract import extract_batches, snapshot
from ingestion.models import TableSpec
from ingestion.registry import load_registry
from ingestion.writer import object_key, read_back, to_parquet_bytes, write_part

pytestmark = pytest.mark.integration

Row = tuple[int, date, Decimal, Decimal]  # trans_id, date, amount, balance

# Граничные значения decimal(12, 2) и даты по обе стороны окна.
EDGE_ROWS: list[Row] = [
    (1, date(2020, 1, 5), Decimal("0.01"), Decimal("-0.01")),
    (2, date(2021, 6, 30), Decimal("9999999999.99"), Decimal("12.60")),
    (3, date(2021, 7, 1), Decimal("-0.01"), Decimal("0.00")),
    (4, date(2022, 1, 1), Decimal("500.00"), Decimal("1.00")),  # за окном
]
WINDOW_END = date(2021, 12, 31)
LOAD_DATE = date(2026, 12, 15)


@pytest.fixture
def trans() -> TableSpec:
    return next(s for s in load_registry() if s.table == "trans")


@pytest.fixture
def trans_rows(
    admin_conn: psycopg.Connection, disposable_schema: str, copy_table: Callable[[str], None]
) -> Callable[[list[Row]], None]:
    copy_table("trans")
    insert = sql.SQL(
        "insert into {} (trans_id, account_id, date, type, amount, balance) "
        "values (%s, 1, %s, 'PRIJEM', %s, %s)"
    ).format(sql.Identifier(disposable_schema, "trans"))

    def add(rows: list[Row]) -> None:
        with admin_conn.cursor() as cur:
            cur.executemany(insert, rows)

    return add


@pytest.fixture
def one_batch(trans: TableSpec) -> pa.RecordBatch:
    row = {"trans_id": 1, "account_id": 1, "date": date(2020, 1, 1), "type": "PRIJEM"}
    row |= {"amount": Decimal("1.00"), "balance": Decimal("1.00")}
    return pa.RecordBatch.from_pylist([row], schema=trans.arrow_schema())


def test_source_checksum_respects_window(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_rows: Callable[[list[Row]], None],
    trans: TableSpec,
) -> None:
    trans_rows(EDGE_ROWS)
    with snapshot(loader_conn):
        checksum = source_checksum(loader_conn, disposable_schema, trans, WINDOW_END)
    assert checksum.row_count == 3
    assert checksum.sums == {"amount": Decimal("9999999999.99"), "balance": Decimal("12.59")}
    assert (checksum.min_date, checksum.max_date) == (date(2020, 1, 5), date(2021, 7, 1))


def test_source_checksum_of_empty_table(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_rows: Callable[[list[Row]], None],
    trans: TableSpec,
) -> None:
    with snapshot(loader_conn):
        checksum = source_checksum(loader_conn, disposable_schema, trans, WINDOW_END)
    assert checksum.row_count == 0
    assert {k: str(v) for k, v in checksum.sums.items()} == {"amount": "0.00", "balance": "0.00"}


def test_postgres_and_parquet_sums_match_to_the_cent(
    loader_conn: psycopg.Connection,
    loader_lake: fs.S3FileSystem,
    lake_prefix: str,
    disposable_schema: str,
    trans_rows: Callable[[list[Row]], None],
    trans: TableSpec,
) -> None:
    # Тест 6 спецификации. chunk_size=2 — несколько частей, как в жизни.
    trans_rows(EDGE_ROWS)
    bucket, source = lake_prefix.split("/", 1)
    run_id = uuid.uuid4()

    with snapshot(loader_conn):
        expected = source_checksum(loader_conn, disposable_schema, trans, WINDOW_END)
        batches = extract_batches(loader_conn, disposable_schema, trans, 2, WINDOW_END)
        written = [
            write_part(loader_lake, bucket, object_key(source, "trans", LOAD_DATE, run_id, n), b)
            for n, b in enumerate(batches)
        ]

    assert [w.row_count for w in written] == [2, 1]
    back = pa.concat_tables([read_back(loader_lake, bucket, w, "trans") for w in written])
    assert lake_checksum(back, trans) == expected


def test_tampered_object_is_detected(
    loader_lake: fs.S3FileSystem,
    admin_lake: fs.S3FileSystem,
    lake_prefix: str,
    one_batch: pa.RecordBatch,
) -> None:
    bucket, source = lake_prefix.split("/", 1)
    key = object_key(source, "trans", LOAD_DATE, uuid.uuid4(), 0)
    written = write_part(loader_lake, bucket, key, one_batch)

    # Подмена корректным Parquet с другой суммой: без сверки sha256 он
    # прочитался бы молча — опасен именно такой случай, а не мусор.
    forged = one_batch.set_column(
        5, "amount", pa.array([Decimal("1000.00")], one_batch.schema.field("amount").type)
    )
    with admin_lake.open_output_stream(f"{bucket}/{key}") as out:
        out.write(to_parquet_bytes(forged))

    with pytest.raises(VerificationError, match="sha256"):
        read_back(loader_lake, bucket, written, "trans")


def test_access_denied_is_config_error_not_retriable(
    loader_lake: fs.S3FileSystem, one_batch: pa.RecordBatch
) -> None:
    # Повтор отказа в доступе отказывал бы вечно, только медленнее.
    with pytest.raises(ConfigError, match="ACCESS_DENIED"):
        write_part(loader_lake, "staging", "_test_probe.parquet", one_batch)
