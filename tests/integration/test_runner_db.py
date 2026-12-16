"""Протокол фиксации целиком: run_load на настоящих Postgres и MinIO.

Каждый тест — строка таблицы отказов (спецификация, раздел 10) или
инвариант протокола. Проверяется не «упало ли», а состояние после:
статусы, манифест, водяной знак.

Изоляция от настоящего журнала: источник называется test_<случайное>.
С source_name = berka тестовый запуск сдвинул бы настоящий водяной знак
trans в meta.ingestion_state. Строки журнала удаляет admin после теста,
объекты лежат под raw/_test_*.
"""

import hashlib
import uuid
from collections.abc import Callable, Iterator
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pytest
from psycopg import sql
from pyarrow import fs

from ingestion import checksum, runner, writer
from ingestion.config import Settings, load_settings
from ingestion.errors import (
    ConfigError,
    SchemaMismatchError,
    StorageUnavailableError,
    VerificationError,
)
from ingestion.journal import commit_run, record_table, register_run, start_table
from ingestion.models import (
    Checksum,
    ColumnSpec,
    ColumnType,
    LoadMode,
    LoadResult,
    Status,
    TableSpec,
)
from ingestion.registry import load_registry
from ingestion.writer import WrittenFile

pytestmark = pytest.mark.integration

LOAD_DATE = date(2022, 1, 1)  # окно trans: date <= 2021-12-31
TRANS_ROWS = [
    (1, date(2020, 1, 5), Decimal("0.01"), Decimal("-0.01")),
    (2, date(2021, 6, 30), Decimal("9999999999.99"), Decimal("12.60")),
    (3, date(2021, 12, 31), Decimal("-0.01"), Decimal("0.00")),
    (4, date(2022, 1, 1), Decimal("500.00"), Decimal("1.00")),  # сегодня: за окном
]


@pytest.fixture
def test_source(admin_conn: psycopg.Connection) -> Iterator[str]:
    """Имя источника для журнала. После теста — удаление его строк."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    try:
        yield name
    finally:
        runs = "select run_id from meta.ingestion_run where source_name = %s"
        with admin_conn.transaction():
            for table in ("ingestion_file", "ingestion_table_load"):
                admin_conn.execute(f"delete from meta.{table} where run_id in ({runs})", (name,))
            admin_conn.execute("delete from meta.ingestion_run where source_name = %s", (name,))


@pytest.fixture
def source_copy(
    admin_conn: psycopg.Connection,
    disposable_schema: str,
    copy_table: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> str:
    """Копии district и trans с известными строками; загрузчик читает их."""
    copy_table("district")
    copy_table("trans")
    admin_conn.execute(
        sql.SQL(
            "insert into {} (a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, "
            "a11, a12, a13, a14, a15, a16) "
            "values (1, 'Hl.m. Praha', 'Prague', 1204953, 0, 0, 0, 1, 1, 100.0, "
            "12541, 0.29, 0.43, 167, 85677, 99107)"
        ).format(sql.Identifier(disposable_schema, "district"))
    )
    with admin_conn.cursor() as cur:
        cur.executemany(
            sql.SQL(
                "insert into {} (trans_id, account_id, date, type, amount, balance) "
                "values (%s, 1, %s, 'PRIJEM', %s, %s)"
            ).format(sql.Identifier(disposable_schema, "trans")),
            TRANS_ROWS,
        )
    monkeypatch.setenv("INGESTION_SOURCE_SCHEMA", disposable_schema)
    monkeypatch.setenv("INGESTION_CHUNK_SIZE", "2")  # trans — две части
    return disposable_schema


@pytest.fixture
def specs(test_source: str) -> list[TableSpec]:
    by_table = {s.table: s for s in load_registry()}
    return [by_table[t].model_copy(update={"source": test_source}) for t in ("district", "trans")]


@pytest.fixture
def key_prefix(lake_prefix: str) -> str:
    return lake_prefix.split("/", 1)[1] + "/"


def run(settings: Settings, specs: list[TableSpec], key_prefix: str) -> uuid.UUID:
    return runner.run_load(settings, specs, key_prefix=key_prefix, load_date=LOAD_DATE)


# --- что видно в журнале --------------------------------------------------


def runs(conn: psycopg.Connection, source: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        "select run_id, status, error_class from meta.ingestion_run where source_name = %s",
        (source,),
    ).fetchall()


def table_loads(conn: psycopg.Connection, run_id: uuid.UUID) -> dict[str, tuple[Any, ...]]:
    rows = conn.execute(
        "select table_name, status, source_checksum, lake_checksum "
        "from meta.ingestion_table_load where run_id = %s",
        (run_id,),
    ).fetchall()
    return {r[0]: r[1:] for r in rows}


def manifest(conn: psycopg.Connection, run_id: uuid.UUID) -> list[tuple[Any, ...]]:
    return conn.execute(
        "select table_name, object_key, sha256 from meta.ingestion_file "
        "where run_id = %s order by object_key",
        (run_id,),
    ).fetchall()


def state(conn: psycopg.Connection, source: str) -> dict[str, date | None]:
    rows = conn.execute(
        "select table_name, watermark from meta.ingestion_state where source_name = %s", (source,)
    ).fetchall()
    return {r[0]: r[1] for r in rows}


# --- тесты -----------------------------------------------------------------


def test_successful_run_is_committed_with_proof(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    run_id = run(load_settings(), specs, key_prefix)

    assert runs(admin_conn, test_source) == [(run_id, "succeeded", None)]
    loads = table_loads(admin_conn, run_id)
    assert {t: s for t, (s, _, _) in loads.items()} == {
        "district": "succeeded",
        "trans": "succeeded",
    }
    for _status, src, lake in loads.values():
        assert src == lake
    assert loads["trans"][1]["sums"] == {"amount": "9999999999.99", "balance": "12.59"}

    # Каждый объект манифеста существует, и байты в MinIO — те же.
    files = manifest(admin_conn, run_id)
    assert [t for t, _, _ in files] == ["district", "trans", "trans"]
    for _, key, sha in files:
        with admin_lake.open_input_stream(f"raw/{key}") as src_stream:
            assert hashlib.sha256(src_stream.read()).hexdigest() == sha

    # Водяной знак — правая граница окна, а не max(date) данных.
    assert state(admin_conn, test_source) == {"district": None, "trans": date(2021, 12, 31)}


def test_schema_change_writes_nothing(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
    lake_prefix: str,
    test_source: str,
) -> None:
    # Тест 7 спецификации.
    admin_conn.execute(
        sql.SQL("alter table {} alter column amount type numeric(14, 2)").format(
            sql.Identifier(source_copy, "trans")
        )
    )
    with pytest.raises(SchemaMismatchError, match="amount"):
        run(load_settings(), specs, key_prefix)

    assert runs(admin_conn, test_source) == []
    assert admin_lake.get_file_info(lake_prefix).type == fs.FileType.NotFound


def test_pii_table_writes_nothing(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    key_prefix: str,
    lake_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Тест 11 спецификации: настоящая berka.client_pii, только чтение каталога.
    monkeypatch.setenv("INGESTION_SOURCE_SCHEMA", "berka")
    pii = TableSpec(
        source=test_source,
        table="client_pii",
        mode=LoadMode.FULL,
        columns=(ColumnSpec(name="client_id", type=ColumnType.INT32, nullable=False),),
        primary_key=("client_id",),
    )
    with pytest.raises(ConfigError, match="нет прав на чтение"):
        run(load_settings(), [pii], key_prefix)

    assert runs(admin_conn, test_source) == []
    assert admin_lake.get_file_info(lake_prefix).type == fs.FileType.NotFound


def test_verification_failure_is_recorded_and_not_committed(
    admin_conn: psycopg.Connection,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = checksum.lake_checksum

    def off_by_a_cent(table: Any, spec: TableSpec) -> Checksum:
        honest = real(table, spec)
        if "amount" not in honest.sums:
            return honest
        sums = honest.sums | {"amount": honest.sums["amount"] + Decimal("0.01")}
        return honest.model_copy(update={"sums": sums})

    monkeypatch.setattr("ingestion.runner.lake_checksum", off_by_a_cent)
    with pytest.raises(VerificationError, match="trans: сверка не сошлась по sums"):
        run(load_settings(), specs, key_prefix)

    [(run_id, status, error_class)] = runs(admin_conn, test_source)
    assert (status, error_class) == ("failed", "VerificationError")
    loads = table_loads(admin_conn, run_id)
    assert {t: s for t, (s, _, _) in loads.items()} == {"district": "failed", "trans": "failed"}
    # Обе стороны сохранены для разбора — и они различаются.
    _, src, lake = loads["trans"]
    assert src is not None and lake is not None and src != lake
    # Файлы остались в манифесте, но запуск не успешен: водяной знак на месте.
    assert len(manifest(admin_conn, run_id)) == 3
    assert state(admin_conn, test_source) == {}


def test_crash_mid_write_leaves_orphans_and_no_watermark(
    admin_conn: psycopg.Connection,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    real = writer.write_part

    def fail_second_trans_part(lake: Any, bucket: str, key: str, batch: Any) -> WrittenFile:
        if "/trans/" in key and key.endswith("part-00001.parquet"):
            raise StorageUnavailableError("MinIO: 503 Slow Down")
        return real(lake, bucket, key, batch)

    monkeypatch.setattr("ingestion.runner.write_part", fail_second_trans_part)
    with pytest.raises(StorageUnavailableError):
        run(load_settings(), specs, key_prefix)

    [(run_id, status, error_class)] = runs(admin_conn, test_source)
    assert (status, error_class) == ("failed", "StorageUnavailableError")
    assert table_loads(admin_conn, run_id)["trans"][0] == "failed"
    trans_files = [k for t, k, _ in manifest(admin_conn, run_id) if t == "trans"]
    assert len(trans_files) == 1 and trans_files[0].endswith("part-00000.parquet")
    assert state(admin_conn, test_source) == {}


# --- инварианты журнала ----------------------------------------------------


def _checksum(amount: str) -> Checksum:
    return Checksum(row_count=1, sums={"amount": Decimal(amount)})


def _result(run_id: uuid.UUID, table: str, source: str, lake: str) -> LoadResult:
    return LoadResult(
        run_id=run_id,
        table=table,
        mode=LoadMode.FULL,
        status=Status.RUNNING,
        rows_extracted=1,
        rows_written=1,
        source_checksum=_checksum(source),
        lake_checksum=_checksum(lake),
    )


def test_commit_is_all_or_nothing(
    loader_conn: psycopg.Connection, admin_conn: psycopg.Connection, test_source: str
) -> None:
    run_id = uuid.uuid4()
    register_run(loader_conn, run_id, test_source, "manual", "test")
    start_table(loader_conn, run_id, "a", LoadMode.FULL, None)
    # Сверка "a" сошлась — иначе её не пропустил бы уже CHECK базы, и тест
    # проверял бы его, а не атомарность фиксации.
    record_table(loader_conn, _result(run_id, "a", "1.00", "1.00"))
    # "b" не дошла до running — фиксация обязана откатиться целиком.
    with pytest.raises(RuntimeError, match="ожидалось 2 таблиц"):
        commit_run(loader_conn, run_id, ["a", "b"])

    assert runs(admin_conn, test_source) == [(run_id, "running", None)]
    assert table_loads(admin_conn, run_id)["a"][0] == "running"


def test_database_refuses_success_without_matching_checksums(
    loader_conn: psycopg.Connection, test_source: str
) -> None:
    # AF-004: защита не держится на том, что код соблюдает инвариант.
    run_id = uuid.uuid4()
    register_run(loader_conn, run_id, test_source, "manual", "test")
    start_table(loader_conn, run_id, "a", LoadMode.FULL, None)
    mismatch = _result(run_id, "a", "1.00", "1.01")
    record_table(loader_conn, mismatch)

    with pytest.raises(psycopg.errors.CheckViolation, match="success_check"):
        loader_conn.execute(
            "update meta.ingestion_table_load set status = 'succeeded' where run_id = %s",
            (run_id,),
        )

    ok = mismatch.model_copy(
        update={"lake_checksum": _checksum("1.00"), "status": Status.SUCCEEDED}
    )
    with pytest.raises(ValueError, match="record_table не ставит succeeded"):
        record_table(loader_conn, ok)
