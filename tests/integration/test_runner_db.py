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
import json
import signal
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pyarrow.parquet as pq
import pytest
import structlog
from psycopg import sql
from pyarrow import fs
from typer.testing import CliRunner

from ingestion import checksum, runner, writer
from ingestion.cli import app
from ingestion.committed import committed_files, read_committed
from ingestion.config import Settings, load_settings
from ingestion.errors import (
    ConfigError,
    LockNotAcquiredError,
    SchemaMismatchError,
    SourceUnavailableError,
    StorageUnavailableError,
    VerificationError,
)
from ingestion.journal import (
    commit_run,
    read_watermark,
    record_table,
    register_run,
    start_table,
)
from ingestion.lake import open_lake
from ingestion.log import configure_logging
from ingestion.models import (
    Checksum,
    ColumnSpec,
    ColumnType,
    LoadMode,
    LoadResult,
    Status,
    TableSpec,
    Window,
)
from ingestion.reconcile import DateMismatch, compare_counts, lake_counts, source_counts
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
    start_table(loader_conn, run_id, "a", LoadMode.FULL, Window())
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
    start_table(loader_conn, run_id, "a", LoadMode.FULL, Window())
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


# --- окна и водяной знак (неделя 5) -----------------------------------------


@pytest.fixture
def trans_only(specs: list[TableSpec]) -> list[TableSpec]:
    return [s for s in specs if s.table == "trans"]


def window_of(conn: psycopg.Connection, run_id: uuid.UUID, table: str) -> tuple[Any, ...]:
    row = conn.execute(
        "select load_mode, window_start, window_end, rows_written, source_checksum, "
        "lake_checksum, status from meta.ingestion_table_load "
        "where run_id = %s and table_name = %s",
        (run_id, table),
    ).fetchone()
    assert row is not None
    return tuple(row)


def trans_ids(conn: psycopg.Connection, lake: fs.S3FileSystem, run_id: uuid.UUID) -> set[int]:
    ids: set[int] = set()
    for table, key, _ in manifest(conn, run_id):
        if table == "trans":
            column = pq.read_table(f"raw/{key}", filesystem=lake, columns=["trans_id"])["trans_id"]
            ids |= {v for v in column.to_pylist() if v is not None}
    return ids


def add_trans(conn: psycopg.Connection, schema: str, row: tuple[Any, ...]) -> None:
    conn.execute(
        sql.SQL(
            "insert into {} (trans_id, account_id, date, type, amount, balance) "
            "values (%s, 1, %s, 'PRIJEM', %s, %s)"
        ).format(sql.Identifier(schema, "trans")),
        row,
    )


def test_late_row_within_lookback_is_picked_up(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 4 спецификации.
    settings = load_settings()
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 1))
    assert state(admin_conn, test_source) == {"trans": date(2021, 12, 31)}

    # Строка «опоздала»: её дата — водяной знак минус день, а появилась она
    # в источнике уже после первого запуска.
    add_trans(admin_conn, source_copy, (5, date(2021, 12, 30), Decimal("7.77"), Decimal("7.77")))
    second = runner.run_load(
        settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 2)
    )

    mode, start, end, *_ = window_of(admin_conn, second, "trans")
    assert (mode, start, end) == ("incremental", date(2021, 12, 29), date(2022, 1, 1))
    assert 5 in trans_ids(admin_conn, admin_lake, second)
    assert state(admin_conn, test_source) == {"trans": date(2022, 1, 1)}


def test_backfill_of_old_window_does_not_roll_watermark_back(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 10 спецификации: состояние — max(window_end), а не последнее окно.
    settings = load_settings()
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 2))
    assert state(admin_conn, test_source) == {"trans": date(2022, 1, 1)}

    old = Window(start=date(2020, 1, 1), end=date(2020, 12, 31))
    backfill = runner.run_load(
        settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 3), backfill=old
    )

    assert window_of(admin_conn, backfill, "trans")[:3] == ("backfill", old.start, old.end)
    assert runs(admin_conn, test_source)[-1][1] == "succeeded"
    assert state(admin_conn, test_source) == {"trans": date(2022, 1, 1)}


def test_failed_table_in_succeeded_run_does_not_move_watermark(
    admin_conn: psycopg.Connection, test_source: str
) -> None:
    # Тест 12 спецификации: противоречие, которое мог бы оставить сломанный
    # код, пишется в журнал напрямую. Представление не должно ему верить (AF-004).
    proof = '{"row_count": 1, "sums": {}, "min_date": null, "max_date": null}'

    def committed_run(table_status: str, window_end: date) -> None:
        run_id = uuid.uuid4()
        admin_conn.execute(
            "insert into meta.ingestion_run (run_id, source_name, triggered_by, code_version, "
            "status, finished_at) values (%s, %s, 'manual', 'test', 'succeeded', now())",
            (run_id, test_source),
        )
        admin_conn.execute(
            "insert into meta.ingestion_table_load (run_id, table_name, load_mode, window_start, "
            "window_end, rows_extracted, rows_written, source_checksum, lake_checksum, status) "
            "values (%s, 'trans', 'incremental', %s, %s, 1, 1, %s, %s, %s)",
            (run_id, window_end, window_end, proof, proof, table_status),
        )

    committed_run("succeeded", date(2021, 1, 1))
    committed_run("failed", date(2030, 1, 1))

    assert state(admin_conn, test_source) == {"trans": date(2021, 1, 1)}


def test_empty_window_commits_and_moves_watermark(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Самый частый случай для статичного источника: в окне нет строк.
    # Водяной знак — граница окна, он двигается с календарём, а не с данными.
    settings = load_settings()
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2023, 1, 1))
    second = runner.run_load(
        settings, trans_only, key_prefix=key_prefix, load_date=date(2023, 1, 5)
    )

    mode, start, end, rows, src, lake, status = window_of(admin_conn, second, "trans")
    assert (mode, start, end) == ("incremental", date(2022, 12, 29), date(2023, 1, 4))
    assert (rows, status) == (0, "succeeded")
    assert src == lake
    assert src["sums"] == {"amount": "0.00", "balance": "0.00"}
    assert manifest(admin_conn, second) == []
    assert state(admin_conn, test_source) == {"trans": date(2023, 1, 4)}


# --- блокировка и зачистка (неделя 5) ----------------------------------------


def _key(source: str) -> str:
    return f"neobank.ingestion:{source}"


def lock_is_free(conn: psycopg.Connection, source: str) -> bool:
    """Пробует взять блокировку источника и сразу отпускает её."""
    row = conn.execute(
        "select pg_try_advisory_lock(hashtextextended(%s, 0))", (_key(source),)
    ).fetchone()
    got = bool(row and row[0])
    if got:
        conn.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", (_key(source),))
    return got


@contextmanager
def lock_held_by_other_session(conn: psycopg.Connection, source: str) -> Iterator[None]:
    conn.execute("select pg_advisory_lock(hashtextextended(%s, 0))", (_key(source),))
    try:
        yield
    finally:
        conn.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", (_key(source),))


def test_second_run_under_held_lock_writes_nothing(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    lake_prefix: str,
    test_source: str,
) -> None:
    # Тест 8 спецификации.
    with (
        lock_held_by_other_session(admin_conn, test_source),
        pytest.raises(LockNotAcquiredError, match="уже грузит другой запуск"),
    ):
        runner.run_load(load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)

    assert runs(admin_conn, test_source) == []
    assert admin_lake.get_file_info(lake_prefix).type == fs.FileType.NotFound


def test_stale_running_run_is_abandoned_by_next_run(
    admin_conn: psycopg.Connection,
    loader_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 9 спецификации. Чужой источник при этом не трогается.
    stale, foreign = uuid.uuid4(), uuid.uuid4()
    foreign_source = f"{test_source}_foreign"
    register_run(loader_conn, stale, test_source, "manual", "test")
    start_table(loader_conn, stale, "trans", LoadMode.FULL, Window())
    register_run(loader_conn, foreign, foreign_source, "manual", "test")
    try:
        new = runner.run_load(
            load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE
        )

        status = {r[0]: r[1:] for r in runs(admin_conn, test_source)}
        assert status[stale] == ("failed", "AbandonedRun")
        assert status[new] == ("succeeded", None)
        finished = admin_conn.execute(
            "select finished_at is not null from meta.ingestion_run where run_id = %s", (stale,)
        ).fetchone()
        assert finished == (True,)
        assert table_loads(admin_conn, stale)["trans"][0] == "failed"
        assert runs(admin_conn, foreign_source) == [(foreign, "running", None)]
    finally:
        admin_conn.execute("delete from meta.ingestion_run where run_id = %s", (foreign,))


def test_locks_of_different_sources_are_independent(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    with lock_held_by_other_session(admin_conn, f"{test_source}_foreign"):
        run_id = runner.run_load(
            load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE
        )
    assert runs(admin_conn, test_source) == [(run_id, "succeeded", None)]


def test_lock_is_released_after_success_and_after_failure(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = load_settings()
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    assert lock_is_free(admin_conn, test_source)

    real = checksum.lake_checksum

    def wrong(table: Any, spec: TableSpec) -> Checksum:
        honest = real(table, spec)
        return honest.model_copy(update={"row_count": honest.row_count + 1})

    monkeypatch.setattr("ingestion.runner.lake_checksum", wrong)
    with pytest.raises(VerificationError):
        runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    assert lock_is_free(admin_conn, test_source)


def test_lost_lock_session_cannot_commit(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Fencing: блокировка и журнал — одна сессия. Сессию с блокировкой убили
    # посреди записи — снята блокировка, но и зафиксировать запуск нечем.
    real = writer.write_part

    def kill_meta_session(lake: Any, bucket: str, key: str, batch: Any) -> WrittenFile:
        # Убивается именно сессия, держащая блокировку (pg_locks), а не
        # «meta по имени»: иначе тест не отличил бы замок на отдельном
        # соединении — там meta жива и запуск зафиксировался бы без замка.
        holder = admin_conn.execute(
            "select pid from pg_locks where locktype = 'advisory' and granted "
            "and objid::bigint = (hashtextextended(%s, 0) & 4294967295)",
            (_key(test_source),),
        ).fetchone()
        assert holder is not None, "блокировку никто не держит"
        admin_conn.execute("select pg_terminate_backend(%s)", holder)
        for _ in range(50):  # завершение асинхронное — дождаться
            alive = admin_conn.execute(
                "select count(*) from pg_stat_activity where pid = %s", holder
            ).fetchone()
            if alive == (0,):
                break
            time.sleep(0.05)
        return real(lake, bucket, key, batch)

    settings = load_settings()
    monkeypatch.setattr("ingestion.runner.write_part", kill_meta_session)
    with pytest.raises(SourceUnavailableError):
        runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)

    [(dead, status, _)] = runs(admin_conn, test_source)
    assert status == "running"  # failed записать было уже некуда
    assert state(admin_conn, test_source) == {}

    monkeypatch.undo()
    retry = runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    status_by_run = {r[0]: r[1:] for r in runs(admin_conn, test_source)}
    assert status_by_run[dead] == ("failed", "AbandonedRun")
    assert status_by_run[retry] == ("succeeded", None)


# --- настоящее убийство процесса и идемпотентность (неделя 5) ----------------

# Загрузчик в отдельном процессе; функция протокола point подменена на
# SIGKILL себе. SIGKILL не перехватывается: ни except, ни finally — ни
# одна строка Python после него не выполнится, fail_run тоже.
_KILL_SCRIPT = """
import os, signal, sys
from datetime import date
from ingestion import runner
from ingestion.config import load_settings
from ingestion.registry import load_registry

point, source, prefix, load_date = sys.argv[1:5]
setattr(runner, point, lambda *a, **k: os.kill(os.getpid(), signal.SIGKILL))
spec = next(s for s in load_registry() if s.table == "trans")
runner.run_load(
    load_settings(),
    [spec.model_copy(update={"source": source})],
    key_prefix=prefix,
    load_date=date.fromisoformat(load_date),
)
"""


def run_and_kill(point: str, source: str, key_prefix: str) -> None:
    proc = subprocess.run(
        [sys.executable, "-c", _KILL_SCRIPT, point, source, key_prefix, LOAD_DATE.isoformat()],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert proc.returncode == -signal.SIGKILL, proc.stderr[-2000:]


def committed_trans_ids(
    conn: psycopg.Connection, lake: fs.S3FileSystem, source: str, spec: TableSpec
) -> list[int]:
    keys = committed_files(conn, source, "trans")
    column = read_committed(lake, "raw", spec, keys, ["trans_id"])["trans_id"]
    return sorted(v for v in column.to_pylist() if v is not None)


def test_kill_between_write_and_commit_loses_nothing_and_duplicates_nothing(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 2 спецификации.
    run_and_kill("commit_run", test_source, key_prefix)

    [(dead, status, _)] = runs(admin_conn, test_source)
    assert status == "running"
    orphans = [key for _, key, _ in manifest(admin_conn, dead)]
    assert len(orphans) == 2  # 3 строки окна, чанки по 2: файлы записаны
    assert all(admin_lake.get_file_info(f"raw/{k}").type == fs.FileType.File for k in orphans)
    assert state(admin_conn, test_source) == {}

    retry = runner.run_load(load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    status_by_run = {r[0]: r[1:] for r in runs(admin_conn, test_source)}
    assert status_by_run[dead] == ("failed", "AbandonedRun")
    assert status_by_run[retry] == ("succeeded", None)

    # Нет потерь, нет дублей: каждый trans_id окна — ровно один раз.
    assert committed_trans_ids(admin_conn, admin_lake, test_source, trans_only[0]) == [1, 2, 3]
    # Сироты есть в MinIO, но не в наборе.
    visible = set(committed_files(admin_conn, test_source, "trans"))
    assert not visible & set(orphans)
    assert all(admin_lake.get_file_info(f"raw/{k}").type == fs.FileType.File for k in orphans)


def test_kill_before_first_write_leaves_only_a_failed_run(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    lake_prefix: str,
    test_source: str,
) -> None:
    # Тест 3 спецификации.
    run_and_kill("write_part", test_source, key_prefix)

    [(dead, status, _)] = runs(admin_conn, test_source)
    assert status == "running"
    assert manifest(admin_conn, dead) == []
    assert admin_lake.get_file_info(lake_prefix).type == fs.FileType.NotFound

    runner.run_load(load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    assert {r[0]: r[1:] for r in runs(admin_conn, test_source)}[dead] == ("failed", "AbandonedRun")


def test_two_runs_without_source_changes_are_idempotent_by_key(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 1 спецификации: инвариант — различные trans_id, а не строки.
    settings, spec = load_settings(), trans_only[0]
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    first = committed_trans_ids(admin_conn, admin_lake, test_source, spec)
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
    second = committed_trans_ids(admin_conn, admin_lake, test_source, spec)

    assert sorted(set(first)) == sorted(set(second)) == [1, 2, 3]
    # На уровне файлов запуск НЕ идемпотентен: lookback перечитал
    # 2021-12-31 и дописал строку 3 ещё раз. Дедупликация — staging.
    assert (len(first), len(second)) == (3, 4)


def test_log_lines_of_a_run_never_carry_previous_run_id(
    loader_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # Регрессия: строка о зачистке несла run_id прошлого запуска процесса.
    configure_logging("json")
    try:
        settings = load_settings()
        first = runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
        register_run(loader_conn, uuid.uuid4(), test_source, "manual", "test")  # «зависший»
        capsys.readouterr()

        second = runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)
        lines = [json.loads(line) for line in capsys.readouterr().err.splitlines() if line]
    finally:
        structlog.reset_defaults()

    assert "stale_runs_abandoned" in [line["event"] for line in lines]
    assert {line.get("run_id") for line in lines} <= {None, str(second)}
    assert str(first) not in {line.get("run_id") for line in lines}


# --- сверка по датам: тест 5 спецификации (неделя 5) ------------------------

LATE_DAY = date(2021, 12, 24)  # W − (lookback + 5) при W = 2021-12-31


def date_mismatches(
    conn: psycopg.Connection, lake: fs.S3FileSystem, schema: str, spec: TableSpec
) -> list[DateMismatch]:
    window = Window(end=read_watermark(conn, spec.source, spec.table))
    return compare_counts(
        source_counts(conn, schema, spec, window), lake_counts(conn, lake, "raw", spec, window)
    )


def load_then_late_row_then_increment(
    settings: Settings,
    admin_conn: psycopg.Connection,
    schema: str,
    specs: list[TableSpec],
    key_prefix: str,
) -> None:
    runner.run_load(settings, specs, key_prefix=key_prefix, load_date=date(2022, 1, 1))
    add_trans(admin_conn, schema, (6, LATE_DAY, Decimal("3.33"), Decimal("3.33")))
    runner.run_load(settings, specs, key_prefix=key_prefix, load_date=date(2022, 1, 2))


def test_late_row_beyond_lookback_is_missed_and_reconcile_finds_it(
    admin_conn: psycopg.Connection,
    loader_conn: psycopg.Connection,
    loader_lake: fs.S3FileSystem,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    # Тест 5 спецификации: проверяется, что документированное ограничение
    # реально существует и страховка на него срабатывает.
    settings, spec = load_settings(), trans_only[0]
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 1))
    # В источнике есть строка от 2022-01-01 — она за водяным знаком,
    # её ещё не загружали, и это не расхождение.
    assert date_mismatches(loader_conn, loader_lake, source_copy, spec) == []

    add_trans(admin_conn, source_copy, (6, LATE_DAY, Decimal("3.33"), Decimal("3.33")))
    runner.run_load(settings, trans_only, key_prefix=key_prefix, load_date=date(2022, 1, 2))

    # Ограничение реально: окно 29.12–01.01 до 24.12 не дотянулось.
    assert 6 not in committed_trans_ids(admin_conn, loader_lake, test_source, spec)
    # Страховка срабатывает — ровно на одной дате. 29–31.12 перечитаны
    # lookback и лежат в наборе дважды, но лишними не считаются.
    assert date_mismatches(loader_conn, loader_lake, source_copy, spec) == [
        DateMismatch(LATE_DAY, source_keys=1, lake_keys=0)
    ]

    runner.run_load(
        settings,
        trans_only,
        key_prefix=key_prefix,
        load_date=date(2022, 1, 3),
        backfill=Window(start=LATE_DAY, end=LATE_DAY),
    )
    assert date_mismatches(loader_conn, loader_lake, source_copy, spec) == []
    assert state(admin_conn, test_source) == {"trans": date(2022, 1, 1)}


def test_reconcile_command_reports_dates_and_backfill_hint(
    admin_conn: psycopg.Connection,
    source_copy: str,
    specs: list[TableSpec],
    trans_only: list[TableSpec],
    key_prefix: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # CLI смотрит в реестр; подменяем его тестовым источником, иначе команда
    # сверяла бы копию с настоящим журналом berka.
    monkeypatch.setattr("ingestion.cli.load_registry", lambda: tuple(specs))
    settings = load_settings()
    cli = CliRunner()

    load_then_late_row_then_increment(settings, admin_conn, source_copy, trans_only, key_prefix)
    result = cli.invoke(app, ["reconcile", "-t", "trans"])
    assert result.exit_code == 1
    assert "2021-12-24: источник 1, озеро 0" in result.stdout
    assert (
        "neobank-ingest load -t trans --backfill-from 2021-12-24 --backfill-to 2021-12-24"
        in result.stdout
    )

    runner.run_load(
        settings,
        trans_only,
        key_prefix=key_prefix,
        load_date=date(2022, 1, 3),
        backfill=Window(start=LATE_DAY, end=LATE_DAY),
    )
    result = cli.invoke(app, ["reconcile", "-t", "trans"])
    assert result.exit_code == 0
    assert result.stdout.startswith("✓ trans")


# --- повторы и обрыв источника (неделя 5) -----------------------------------


def test_source_connection_lost_is_recorded_as_retriable(
    admin_conn: psycopg.Connection,
    source_copy: str,
    trans_only: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Обрыв убивает курсор вместе со снимком — повторять выборку не на чем:
    # запуск падает целиком, класс ошибки — из нашей иерархии, а не драйвера.
    real = writer.write_part

    def kill_source_session(lake: Any, bucket: str, key: str, batch: Any) -> WrittenFile:
        admin_conn.execute(
            "select pg_terminate_backend(pid) from pg_stat_activity "
            "where application_name = 'neobank-ingest:source'"
        )
        return real(lake, bucket, key, batch)

    monkeypatch.setattr("ingestion.runner.write_part", kill_source_session)
    with pytest.raises(SourceUnavailableError, match="Postgres"):
        runner.run_load(load_settings(), trans_only, key_prefix=key_prefix, load_date=LOAD_DATE)

    [(_, status, error_class)] = runs(admin_conn, test_source)
    assert (status, error_class) == ("failed", "SourceUnavailableError")


class _FlakyFirstPut:
    """Настоящее хранилище, у которого первый PUT падает временной ошибкой."""

    def __init__(self, real: fs.S3FileSystem) -> None:
        self.real, self.puts = real, 0

    def open_output_stream(self, path: str) -> Any:
        self.puts += 1
        if self.puts == 1:
            raise OSError("AWS Error SLOW_DOWN during CreateMultipartUpload: 503 Slow Down")
        return self.real.open_output_stream(path)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.real, name)


def test_storage_retries_are_transparent_to_the_protocol(
    admin_conn: psycopg.Connection,
    source_copy: str,
    specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flaky: list[_FlakyFirstPut] = []

    def open_flaky_lake(settings: Any) -> Any:
        flaky.append(_FlakyFirstPut(open_lake(settings)))
        return flaky[-1]

    monkeypatch.setattr("ingestion.runner.open_lake", open_flaky_lake)
    monkeypatch.setattr("ingestion.writer._sleep", lambda _s: None)
    run_id = runner.run_load(load_settings(), specs, key_prefix=key_prefix, load_date=LOAD_DATE)

    assert runs(admin_conn, test_source) == [(run_id, "succeeded", None)]
    assert len(manifest(admin_conn, run_id)) == 3  # district + две части trans
    assert flaky[0].puts == 4  # три файла и одна неудачная попытка
    for _status, src, lake in table_loads(admin_conn, run_id).values():
        assert src == lake
