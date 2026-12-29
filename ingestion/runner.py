"""Протокол фиксации загрузки (спецификация, раздел 3).

    advisory-блокировка источника   — не получена: выход без единой записи
    зачистка зависших running       — под блокировкой их владельцы мертвы
    сверка схемы всех таблиц        — до записи о запуске: отказ его не оставляет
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

Окна (раздел 8): full — без окна; incremental — от водяного знака с
lookback по вчерашний день, при пустом состоянии — backfill всей истории;
явный backfill — окно, заданное человеком. Планы всех таблиц считаются до
регистрации запуска: неверный план ничего не оставляет в журнале.
"""

import subprocess
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Protocol
from uuid import UUID

import psycopg
import pyarrow as pa
import structlog
from pyarrow import fs

from ingestion.checksum import lake_checksum, merge_checksums, source_checksum
from ingestion.config import Settings
from ingestion.errors import (
    ConfigError,
    LockNotAcquiredError,
    SourceUnavailableError,
    VerificationError,
)
from ingestion.extract import extract_batches, snapshot
from ingestion.journal import (
    Trigger,
    abandon_stale_runs,
    add_file,
    commit_run,
    fail_run,
    read_watermark,
    record_table,
    register_run,
    start_table,
    try_lock_source,
    unlock_source,
)
from ingestion.lake import open_lake
from ingestion.log import bind_run, get_logger, new_run_id
from ingestion.models import Checksum, LoadMode, LoadResult, Status, TableSpec, Window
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


Plan = tuple[LoadMode, Window]


def plan_window(
    spec: TableSpec,
    *,
    load_date: date,
    watermark: date | None,
    lookback_days: int,
    backfill: Window | None = None,
) -> Plan:
    """Режим и окно таблицы в этом запуске (спецификация, раздел 8).

    window_start = watermark − lookback   (включительно: поздние данные)
    window_end   = load_date − 1          (сегодня не завершён в живой системе)

    Чистая функция: водяной знак читает вызывающий код.
    """
    yesterday = load_date - timedelta(days=1)
    if spec.mode is LoadMode.FULL:
        if backfill is not None:
            message = f"{spec.table}: backfill с окном — только для incremental, это full"
            raise ConfigError(message)
        return LoadMode.FULL, Window()

    if backfill is not None:
        if backfill.end is None or backfill.end > yesterday:
            message = f"{spec.table}: правая граница backfill обязательна и не позже {yesterday}"
            raise ConfigError(message)
        return LoadMode.BACKFILL, backfill

    if watermark is None:
        return LoadMode.BACKFILL, Window(end=yesterday)

    start = watermark - timedelta(days=lookback_days)
    if start > yesterday:
        # Водяной знак в будущем относительно load_date: часы отстают или
        # журнал испорчен. Молча загрузить «пустое» окно было бы хуже.
        message = f"{spec.table}: водяной знак {watermark} не согласуется с load_date {load_date}"
        raise ConfigError(message)
    return LoadMode.INCREMENTAL, Window(start=start, end=yesterday)


class Extractor(Protocol):
    """Сторона источника в протоколе — всё, что зависит от источника.

    Ядро протокола (блокировка, зачистка, план, журнал, запись, сверка,
    фиксация) одно для всех источников (спецификация, раздел 16: API НБУ —
    «по тому же контракту»). Экстрактор отвечает на два вопроса: какие
    контрольные суммы у окна в источнике и какие в нём строки.
    """

    def checksum(self, spec: TableSpec, window: Window) -> Checksum: ...

    def batches(self, spec: TableSpec, window: Window) -> Iterator[pa.RecordBatch]: ...


OpenExtractor = Callable[[Sequence[TableSpec]], AbstractContextManager[Extractor]]


class PostgresExtractor:
    """Источник-таблица Postgres: суммы и строки — в одном снимке."""

    def __init__(self, conn: psycopg.Connection, db_schema: str, chunk_size: int) -> None:
        self.conn, self.db_schema, self.chunk_size = conn, db_schema, chunk_size

    def checksum(self, spec: TableSpec, window: Window) -> Checksum:
        return source_checksum(self.conn, self.db_schema, spec, window)

    def batches(self, spec: TableSpec, window: Window) -> Iterator[pa.RecordBatch]:
        return extract_batches(self.conn, self.db_schema, spec, self.chunk_size, window)


@contextmanager
def open_postgres(settings: Settings, specs: Sequence[TableSpec]) -> Iterator[Extractor]:
    """Подключение, сверка схемы всех таблиц (до регистрации запуска), снимок."""
    try:
        # application_name — подпись в pg_stat_activity и pg_locks.
        src = psycopg.connect(
            settings.source.conninfo(), autocommit=True, application_name="neobank-ingest:source"
        )
    except psycopg.OperationalError as exc:
        message = f"Postgres недоступен: {exc}"
        raise SourceUnavailableError(message) from exc
    with src:
        for spec in specs:
            check_source_schema(src, settings.source.db_schema, spec)
        with snapshot(src):
            yield PostgresExtractor(src, settings.source.db_schema, settings.loader.chunk_size)


def run_load(
    settings: Settings,
    specs: Sequence[TableSpec],
    *,
    triggered_by: Trigger = "manual",
    key_prefix: str = "",
    load_date: date | None = None,
    backfill: Window | None = None,
) -> UUID:
    """Загрузка таблиц Postgres-источника одним запуском. Возвращает run_id.

    backfill — явное окно для incremental-таблиц: досыпка пропущенного или
    повторная загрузка периода (раздел 9). Водяной знак он не откатит:
    состояние — max(window_end).

    key_prefix — только для тестов: объекты под raw/_test_*/, а не рядом
    с настоящими данными.
    """
    return execute_run(
        settings,
        specs,
        lambda selected: open_postgres(settings, selected),
        triggered_by=triggered_by,
        key_prefix=key_prefix,
        load_date=load_date,
        backfill=backfill,
    )


def execute_run(
    settings: Settings,
    specs: Sequence[TableSpec],
    open_extractor: OpenExtractor,
    *,
    triggered_by: Trigger = "manual",
    key_prefix: str = "",
    load_date: date | None = None,
    backfill: Window | None = None,
    earliest: date | None = None,
) -> UUID:
    """Протокол фиксации для любого источника (спецификация, раздел 3).

    earliest — начало доступной истории для источников без «начала
    таблицы» (API): окно без левой границы начинается с него.
    """
    sources = {s.source for s in specs}
    if len(sources) != 1:
        message = f"один запуск — один источник, получено: {sorted(sources)}"
        raise ConfigError(message)
    source = sources.pop()
    load_date = load_date or datetime.now(UTC).date()
    # Контекст лога — с чистого листа: до регистрации run_id ещё нет, и без
    # очистки строки о блокировке и зачистке несли бы run_id прошлого запуска
    # в этом процессе (оркестраторы переиспользуют рабочие процессы).
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(source=source)

    try:
        meta = psycopg.connect(
            settings.source.conninfo(), autocommit=True, application_name="neobank-ingest:meta"
        )
    except psycopg.OperationalError as exc:
        message = f"Postgres недоступен: {exc}"
        raise SourceUnavailableError(message) from exc

    with meta:
        if not try_lock_source(meta, source):
            message = f"источник {source} уже грузит другой запуск"
            raise LockNotAcquiredError(message)
        try:
            return _locked_run(
                settings,
                specs,
                open_extractor,
                meta,
                source,
                triggered_by=triggered_by,
                key_prefix=key_prefix,
                load_date=load_date,
                backfill=backfill,
                earliest=earliest,
            )
        finally:
            if not meta.broken:
                unlock_source(meta, source)


def _locked_run(
    settings: Settings,
    specs: Sequence[TableSpec],
    open_extractor: OpenExtractor,
    meta: psycopg.Connection,
    source: str,
    *,
    triggered_by: Trigger,
    key_prefix: str,
    load_date: date,
    backfill: Window | None,
    earliest: date | None,
) -> UUID:
    """Тело запуска под блокировкой источника."""
    log = get_logger()
    stale = abandon_stale_runs(meta, source)
    if stale:
        log.warning("stale_runs_abandoned", runs=[str(r) for r in stale])

    with open_extractor(specs) as extractor:
        plans = {
            spec.table: _with_earliest(
                plan_window(
                    spec,
                    load_date=load_date,
                    watermark=read_watermark(meta, source, spec.table),
                    lookback_days=settings.loader.lookback_days,
                    backfill=backfill,
                ),
                earliest,
            )
            for spec in specs
        }

        run_id = new_run_id()
        bind_run(run_id, source)
        register_run(meta, run_id, source, triggered_by, code_version())
        log.info(
            "run_registered",
            load_date=str(load_date),
            plans={t: f"{m} {w.start}..{w.end}" for t, (m, w) in plans.items()},
        )

        try:
            lake = open_lake(settings.lake)
            for spec in specs:
                _load_table(
                    extractor,
                    meta,
                    lake,
                    settings,
                    spec,
                    plans[spec.table],
                    run_id,
                    load_date,
                    key_prefix,
                )
            commit_run(meta, run_id, [s.table for s in specs])
        except BaseException as exc:
            # BaseException: и Ctrl+C должен оставить failed, а не running.
            # Обрыв источника — в классе нашей иерархии и в журнале, и
            # наружу: класс ошибки на дашборде отвечает «можно ли
            # повторить», а OperationalError из psycopg на это не отвечает.
            recorded: BaseException = (
                SourceUnavailableError(f"Postgres: {exc}")
                if isinstance(exc, psycopg.OperationalError)
                else exc
            )
            log.error("run_failed", error_class=type(recorded).__name__, error=str(recorded))
            try:
                fail_run(meta, run_id, recorded)
            except Exception:  # исходная ошибка важнее ошибки записи в журнал
                # Запуск останется running; его зачистит следующий под блокировкой.
                log.exception("fail_run_failed")
            if recorded is not exc:
                raise recorded from exc
            raise

    log.info("run_committed")
    return run_id


def _with_earliest(plan: Plan, earliest: date | None) -> Plan:
    mode, window = plan
    if earliest is None or mode is LoadMode.FULL or window.start is not None:
        return plan
    assert window.end is not None  # incremental и backfill всегда с правой границей
    if earliest > window.end:
        message = f"окно до {window.end} раньше начала доступной истории {earliest}"
        raise ConfigError(message)
    return mode, Window(start=earliest, end=window.end)


def _load_table(
    extractor: Extractor,
    meta: psycopg.Connection,
    lake: fs.S3FileSystem,
    settings: Settings,
    spec: TableSpec,
    plan: Plan,
    run_id: UUID,
    load_date: date,
    key_prefix: str,
) -> None:
    log = get_logger()
    bucket = settings.lake.bucket
    mode, window = plan

    with structlog.contextvars.bound_contextvars(table=spec.table):
        start_table(meta, run_id, spec.table, mode, window)
        expected = extractor.checksum(spec, window)

        written: list[WrittenFile] = []
        rows_extracted = 0
        for part, batch in enumerate(extractor.batches(spec, window)):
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
                window_start=window.start,
                window_end=window.end,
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
