"""Командная строка загрузчика: neobank-ingest.

Коды выхода — интерфейс для оркестратора (неделя 29): он не читает
логи, он смотрит на код выхода.

    0   запуск зафиксирован (reconcile: расхождений нет)
    75  RetriableError — временный отказ, можно повторить (EX_TEMPFAIL)
    1   FatalError или непонятная ошибка — не повторять, нужен человек
    2   неверные аргументы

Логи — в stderr, результат — в stdout: RUN=$(neobank-ingest load)
получает чистый run_id.
"""

from datetime import datetime
from typing import Annotated, Final, NoReturn

import duckdb
import psycopg
import typer
from pydantic import ValidationError

from ingestion.config import Settings, load_settings
from ingestion.errors import FatalError, IngestionError, RetriableError
from ingestion.journal import read_watermark
from ingestion.lake import open_lake
from ingestion.log import configure_logging
from ingestion.models import TableSpec, Window
from ingestion.nbu import run_nbu_load
from ingestion.reconcile import compare_counts, lake_counts, source_counts
from ingestion.registry import load_registry
from ingestion.runner import run_load
from ingestion.schema_check import check_source_schema
from ingestion.warehouse import load_raw, raw_table

EXIT_FATAL: Final = 1
EXIT_USAGE: Final = 2
EXIT_RETRIABLE: Final = 75

app = typer.Typer(
    help="Загрузчик NeoBank: источник → Parquet в MinIO (бакет raw).",
    no_args_is_help=True,
    # Трассировка на экран с подсветкой кода прячет главное — класс ошибки
    # и её текст. Полная трассировка остаётся в логе.
    pretty_exceptions_enable=False,
)

TablesOption = Annotated[
    list[str] | None,
    typer.Option("--table", "-t", help="Таблица реестра; можно несколько. По умолчанию — все."),
]


def _fail(message: str, code: int) -> NoReturn:
    typer.echo(message, err=True)
    raise typer.Exit(code)


def _settings() -> Settings:
    try:
        settings = load_settings()
    except ValidationError as exc:
        _fail(f"конфигурация: {exc}", EXIT_FATAL)
    configure_logging(settings.loader.log_format)
    return settings


# Источники-API: у них нет схемы Postgres для check и SQL-стороны для
# reconcile. Остальные источники реестра — таблицы Postgres.
API_SOURCES: Final = frozenset({"nbu"})


def _select(names: list[str] | None, *, api: bool | None = None) -> list[TableSpec]:
    """Таблицы реестра; api=True — только API-источники, False — только Postgres."""
    try:
        specs = list(load_registry())
    except IngestionError as exc:
        _fail(str(exc), EXIT_FATAL)
    if api is not None:
        specs = [s for s in specs if (s.source in API_SOURCES) is api]
    if not names:
        return specs
    known = {s.table for s in specs}
    unknown = sorted(set(names) - known)
    if unknown:
        _fail(f"нет в реестре: {', '.join(unknown)}; есть: {', '.join(sorted(known))}", EXIT_USAGE)
    # Порядок реестра, а не порядок аргументов: справочники раньше фактов.
    return [s for s in specs if s.table in names]


@app.command()
def tables() -> None:
    """Показать реестр таблиц. Ничего не подключает."""
    for spec in _select(None):
        sums = f"  суммы: {', '.join(spec.money_columns)}" if spec.money_columns else ""
        head = f"{spec.source:<6} {spec.table:<15} {spec.mode:<12}"
        typer.echo(f"{head} {len(spec.columns):>2} колонок{sums}")


@app.command()
def check(table: TablesOption = None) -> None:
    """Сверить схему источника с реестром, ничего не записывая.

    В отличие от load не останавливается на первом расхождении:
    показывает все сразу.
    """
    settings = _settings()
    specs = _select(table, api=False)
    problems = 0
    try:
        with psycopg.connect(settings.source.conninfo(), autocommit=True) as conn:
            for spec in specs:
                try:
                    check_source_schema(conn, settings.source.db_schema, spec)
                except FatalError as exc:
                    problems += 1
                    typer.echo(f"✗ {spec.table}: {exc}")
                else:
                    typer.echo(f"✓ {spec.table}")
    except psycopg.OperationalError as exc:
        _fail(f"Postgres недоступен: {exc}", EXIT_RETRIABLE)
    if problems:
        _fail(f"расхождений: {problems}", EXIT_FATAL)


DateOption = Annotated[datetime | None, typer.Option(formats=["%Y-%m-%d"])]


@app.command()
def load(
    table: TablesOption = None,
    backfill_from: DateOption = None,
    backfill_to: DateOption = None,
    source: Annotated[
        str | None, typer.Option(help="nbu — API НБУ; по умолчанию — таблицы Postgres (berka).")
    ] = None,
) -> None:
    """Загрузить таблицы одним запуском. В stdout — run_id.

    Без --backfill-*: incremental-таблицы — от водяного знака с lookback.
    С --backfill-to [и --backfill-from]: явное окно, только для
    incremental-таблиц (-t trans). Водяной знак назад не откатывается.
    """
    backfill = None
    if backfill_from is not None and backfill_to is None:
        _fail("--backfill-from без --backfill-to: правая граница окна обязательна", EXIT_USAGE)
    if backfill_to is not None:
        try:
            backfill = Window(
                start=backfill_from.date() if backfill_from else None, end=backfill_to.date()
            )
        except ValidationError as exc:
            _fail(f"окно backfill: {exc.errors()[0]['msg']}", EXIT_USAGE)
    if source is not None and source not in API_SOURCES:
        _fail(
            f"--source: известны {', '.join(sorted(API_SOURCES))}; без флага — Postgres", EXIT_USAGE
        )
    settings = _settings()
    specs = _select(table, api=source is not None)
    loader = run_nbu_load if source == "nbu" else run_load
    try:
        run_id = loader(
            settings,
            specs,
            backfill=backfill,
            triggered_by="backfill" if backfill else "manual",
        )
    except RetriableError as exc:
        _fail(f"{type(exc).__name__}: {exc} — можно повторить", EXIT_RETRIABLE)
    except FatalError as exc:
        _fail(f"{type(exc).__name__}: {exc} — нужен разбор, не повторять", EXIT_FATAL)
    typer.echo(run_id)


_MAX_SHOWN = 20


@app.command()
def reconcile(table: TablesOption = None, since: DateOption = None) -> None:
    """Сверить источник и озеро по датам — страховка от опозданий сильнее lookback.

    Для incremental-таблиц сравнивает число различных ключей на каждую дату
    по водяной знак включительно. Расхождение — код 1 и команда бэкфилла.
    """
    settings = _settings()
    specs = [s for s in _select(table, api=False) if s.watermark_column is not None]
    if not specs:
        _fail("сверка по датам — только для incremental-таблиц (с колонкой даты)", EXIT_USAGE)
    lake = open_lake(settings.lake)
    mismatched = 0
    try:
        with (
            psycopg.connect(settings.source.conninfo(), autocommit=True) as src,
            psycopg.connect(settings.source.conninfo(), autocommit=True) as meta,
        ):
            for spec in specs:
                mark = read_watermark(meta, spec.source, spec.table)
                if mark is None:
                    typer.echo(f"– {spec.table}: ещё ни разу не зафиксирована, сверять нечего")
                    continue
                window = Window(start=since.date() if since else None, end=mark)
                diff = compare_counts(
                    source_counts(src, settings.source.db_schema, spec, window),
                    lake_counts(meta, lake, settings.lake.bucket, spec, window),
                )
                if not diff:
                    typer.echo(f"✓ {spec.table}: по {mark} включительно совпадает")
                    continue
                mismatched += 1
                typer.echo(f"✗ {spec.table}: расхождений по датам — {len(diff)}")
                for d in diff[:_MAX_SHOWN]:
                    typer.echo(f"    {d.day}: источник {d.source_keys}, озеро {d.lake_keys}")
                if len(diff) > _MAX_SHOWN:
                    typer.echo(f"    … и ещё {len(diff) - _MAX_SHOWN}")
                typer.echo(
                    f"  досыпать: neobank-ingest load -t {spec.table} "
                    f"--backfill-from {diff[0].day} --backfill-to {diff[-1].day}"
                )
    except psycopg.OperationalError as exc:
        _fail(f"Postgres недоступен: {exc}", EXIT_RETRIABLE)
    except OSError as exc:
        _fail(f"MinIO недоступен: {exc}", EXIT_RETRIABLE)
    if mismatched:
        _fail(f"таблиц с расхождениями: {mismatched}", EXIT_FATAL)


@app.command()
def warehouse(table: TablesOption = None) -> None:
    """Догрузить зафиксированные файлы озера в DuckDB (слой raw).

    Только файлы успешных запусков, по манифесту. Повторный запуск
    догружает новые; уже загруженные пропускает.
    """
    settings = _settings()
    specs = _select(table)
    path = settings.warehouse.path
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with (
            psycopg.connect(settings.source.conninfo(), autocommit=True) as meta,
            duckdb.connect(str(path)) as con,
        ):
            result = load_raw(con, meta, open_lake(settings.lake), settings.lake.bucket, specs)
            totals = {
                name: con.execute(f"select count(*) from {raw_table(spec)}").fetchone()
                for spec in specs
                if (name := f"{spec.source}__{spec.table}")
            }
    except psycopg.OperationalError as exc:
        _fail(f"Postgres недоступен: {exc}", EXIT_RETRIABLE)
    except duckdb.IOException as exc:
        # Файл DuckDB занят другим процессом: у DuckDB один писатель.
        _fail(f"хранилище {path} занято: {exc}", EXIT_RETRIABLE)
    except RetriableError as exc:
        _fail(f"{type(exc).__name__}: {exc} — можно повторить", EXIT_RETRIABLE)
    except FatalError as exc:
        _fail(f"{type(exc).__name__}: {exc} — нужен разбор, не повторять", EXIT_FATAL)
    for name, total in totals.items():
        added = result.tables.get(name)
        change = f"+{added.files} файлов, +{added.rows} строк" if added else "без изменений"
        typer.echo(f"raw.{name:<22} {change:<32} всего {total[0] if total else 0}")
    typer.echo(f"{path}  (уже загруженных файлов пропущено: {result.skipped_files})")
