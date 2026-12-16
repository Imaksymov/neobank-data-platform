"""Протокол фиксации загрузки (спецификация, раздел 3).

    сверка схемы всех таблиц        — до любой записи: отказ ничего не оставляет
    register_run (running)          — сразу зафиксирован: падение оставит след
    snapshot источника:
        по каждой таблице:
            start_table (running)
            суммы источника         — SQL в том же снимке
            чанк → PUT → манифест   — каждый объект учтён сразу после записи
            обратное чтение         — sha256 и суммы по файлам
            record_table            — обе стороны сверки; расхождение → failed
    commit_run                      — одна транзакция: момент истины
    любая ошибка → fail_run         — failed с классом и текстом ошибки

Два подключения: source держит снимок repeatable read read only на всё
извлечение, meta пишет журнал короткими транзакциями. Оба в autocommit:
снимок открывает snapshot() явной транзакцией, а сверка схемы до неё
не должна неявно начать транзакцию read committed.

Не входит в неделю 4 (спецификация, раздел 16): advisory-блокировка и
зачистка зависших running, окна от водяного знака, повторы через tenacity.
Таблица incremental пока грузится как первый запуск при пустом
состоянии — backfill всей истории по вчерашний день (раздел 6).
"""

import subprocess
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import UUID

import psycopg
import structlog
from pyarrow import fs

from ingestion.checksum import lake_checksum, merge_checksums, source_checksum
from ingestion.config import Settings
from ingestion.errors import ConfigError, SourceUnavailableError, VerificationError
from ingestion.extract import extract_batches, snapshot
from ingestion.journal import (
    Trigger,
    add_file,
    commit_run,
    fail_run,
    record_table,
    register_run,
    start_table,
)
from ingestion.lake import open_lake
from ingestion.log import bind_run, get_logger, new_run_id
from ingestion.models import LoadMode, LoadResult, Status, TableSpec
from ingestion.schema_check import check_source_schema
from ingestion.writer import WrittenFile, object_key, read_back, write_part

_REPO = Path(__file__).resolve().parents[1]


def code_version() -> str:
    """git sha кода, которым получены данные; -dirty при незакоммиченных правках.

    Без -dirty два запуска с разным кодом выглядели бы в журнале одинаково.
    Неотслеживаемые файлы тоже считаются: новый модуль — такая же правка.
    """
    try:
        sha = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=_REPO, capture_output=True, text=True, check=True
        ).stdout.strip()
        dirty = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=_REPO,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return f"{sha}-dirty" if dirty else sha


def mode_and_window(spec: TableSpec, load_date: date) -> tuple[LoadMode, date | None]:
    """full — без окна; incremental при пустом состоянии — backfill по вчера.

    Сегодняшний день не загружается: в живой системе он не завершён
    (спецификация, раздел 8).
    """
    if spec.mode is LoadMode.INCREMENTAL:
        return LoadMode.BACKFILL, load_date - timedelta(days=1)
    return LoadMode.FULL, None


def run_load(
    settings: Settings,
    specs: Sequence[TableSpec],
    *,
    triggered_by: Trigger = "manual",
    key_prefix: str = "",
    load_date: date | None = None,
) -> UUID:
    """Загружает таблицы одного источника одним запуском. Возвращает run_id.

    key_prefix — только для тестов: объекты под raw/_test_*/, а не рядом
    с настоящими данными.
    """
    sources = {s.source for s in specs}
    if len(sources) != 1:
        message = f"один запуск — один источник, получено: {sorted(sources)}"
        raise ConfigError(message)
    source = sources.pop()
    load_date = load_date or datetime.now(UTC).date()
    log = get_logger()

    try:
        src = psycopg.connect(settings.source.conninfo(), autocommit=True)
        meta = psycopg.connect(settings.source.conninfo(), autocommit=True)
    except psycopg.OperationalError as exc:
        message = f"Postgres недоступен: {exc}"
        raise SourceUnavailableError(message) from exc

    with src, meta:
        for spec in specs:
            check_source_schema(src, settings.source.db_schema, spec)

        run_id = new_run_id()
        bind_run(run_id, source)
        register_run(meta, run_id, source, triggered_by, code_version())
        log.info("run_registered", tables=[s.table for s in specs], load_date=str(load_date))

        try:
            lake = open_lake(settings.lake)
            with snapshot(src):
                for spec in specs:
                    _load_table(src, meta, lake, settings, spec, run_id, load_date, key_prefix)
            commit_run(meta, run_id, [s.table for s in specs])
        except BaseException as exc:
            # BaseException: и Ctrl+C должен оставить failed, а не running.
            log.error("run_failed", error_class=type(exc).__name__, error=str(exc))
            try:
                fail_run(meta, run_id, exc)
            except Exception:  # исходная ошибка важнее ошибки записи в журнал
                # Запуск останется running; его зачистит следующий (неделя 5).
                log.exception("fail_run_failed")
            if isinstance(exc, psycopg.OperationalError):
                message = f"Postgres: {exc}"
                raise SourceUnavailableError(message) from exc
            raise

        log.info("run_committed")
        return run_id


def _load_table(
    src: psycopg.Connection,
    meta: psycopg.Connection,
    lake: fs.S3FileSystem,
    settings: Settings,
    spec: TableSpec,
    run_id: UUID,
    load_date: date,
    key_prefix: str,
) -> None:
    log = get_logger()
    db_schema, bucket = settings.source.db_schema, settings.lake.bucket
    mode, window_end = mode_and_window(spec, load_date)

    with structlog.contextvars.bound_contextvars(table=spec.table):
        start_table(meta, run_id, spec.table, mode, window_end)
        expected = source_checksum(src, db_schema, spec, window_end)

        written: list[WrittenFile] = []
        rows_extracted = 0
        batches = extract_batches(src, db_schema, spec, settings.loader.chunk_size, window_end)
        for part, batch in enumerate(batches):
            rows_extracted += batch.num_rows
            key = key_prefix + object_key(spec.source, spec.table, load_date, run_id, part)
            file = write_part(lake, bucket, key, batch)
            add_file(meta, run_id, spec.table, load_date, file)
            written.append(file)

        # По одному файлу: в памяти никогда не больше одной части.
        actual = merge_checksums(
            spec, (lake_checksum(read_back(lake, bucket, w, spec.table), spec) for w in written)
        )
        rows_written = sum(w.row_count for w in written)
        verified = expected == actual and rows_extracted == rows_written

        record_table(
            meta,
            LoadResult(
                run_id=run_id,
                table=spec.table,
                mode=mode,
                status=Status.RUNNING if verified else Status.FAILED,
                window_end=window_end,
                rows_extracted=rows_extracted,
                rows_written=rows_written,
                source_checksum=expected,
                lake_checksum=actual,
                files=tuple(w.object_key for w in written),
            ),
        )
        if not verified:
            raise VerificationError(
                spec.table,
                source={"rows": rows_extracted, **expected.model_dump(mode="json")},
                lake={"rows": rows_written, **actual.model_dump(mode="json")},
            )
        log.info("table_verified", rows=rows_written, files=len(written))
