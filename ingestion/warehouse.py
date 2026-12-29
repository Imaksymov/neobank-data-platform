"""Озеро → DuckDB, слой raw (неделя 8).

Что читается: только файлы из манифеста успешных запусков
(committed_manifest), никогда не листинг бакета — сироты неуспешных и
убитых запусков в хранилище не попадают.

Что пишется: строки файла как есть плюс метаколонки
- _source_file — ключ объекта Parquet: строку можно проследить до файла
  и запуска;
- _loaded_at  — момент фиксации запуска в озере (UTC). По нему staging
  выбирает последнюю версию строки при дедупликации дублей lookback;
- _run_id     — запуск, привёзший строку.

Идемпотентность: журнал raw._loaded_files. Файл грузится одной
транзакцией DuckDB — строки и отметка «загружен» вместе; повторный
запуск догружает только новые файлы, упавший не оставляет половины файла.

Целостность сквозная: перед вставкой — размер и sha256 против манифеста
(read_back), схема файла против реестра; после — число вставленных строк
против манифеста.

Дубли от lookback здесь остаются — это сырой слой. Дедупликация —
staging (неделя 14).
"""

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Final

import duckdb
import psycopg
from pyarrow import fs

from ingestion.committed import committed_manifest
from ingestion.errors import SchemaMismatchError, VerificationError
from ingestion.log import get_logger
from ingestion.models import ColumnSpec, ColumnType, TableSpec
from ingestion.writer import WrittenFile, read_back

RAW_SCHEMA: Final = "raw"
_LOADED: Final = f"{RAW_SCHEMA}._loaded_files"


def duck_type(column: ColumnSpec) -> str:
    match column.type:
        case ColumnType.INT32:
            return "integer"
        case ColumnType.INT64:
            return "bigint"
        case ColumnType.DATE:
            return "date"
        case ColumnType.STRING:
            return "varchar"
        case ColumnType.DECIMAL:
            return f"decimal({column.precision}, {column.scale})"


def raw_table(spec: TableSpec) -> str:
    """raw.<источник>__<таблица> — та же пара, что в именах staging-моделей
    dbt: stg_<источник>__<сущность> (CLAUDE.md)."""
    return f'{RAW_SCHEMA}."{spec.source}__{spec.table}"'


def ensure_tables(con: duckdb.DuckDBPyConnection, specs: Sequence[TableSpec]) -> None:
    con.execute(f"create schema if not exists {RAW_SCHEMA}")
    con.execute(
        f"create table if not exists {_LOADED} ("
        "object_key varchar primary key, run_id uuid not null, source varchar not null, "
        "table_name varchar not null, row_count bigint not null, sha256 varchar not null, "
        "loaded_at timestamptz not null default current_timestamp)"
    )
    for spec in specs:
        columns = [
            f'"{c.name}" {duck_type(c)}{"" if c.nullable else " not null"}' for c in spec.columns
        ]
        columns += [
            "_loaded_at timestamptz not null",
            "_source_file varchar not null",
            "_run_id uuid not null",
        ]
        con.execute(f"create table if not exists {raw_table(spec)} ({', '.join(columns)})")


@dataclass
class TableLoad:
    files: int = 0
    rows: int = 0


@dataclass
class WarehouseLoad:
    tables: dict[str, TableLoad] = field(default_factory=dict)
    skipped_files: int = 0  # уже загружены раньше


def load_raw(
    con: duckdb.DuckDBPyConnection,
    meta: psycopg.Connection,
    lake: fs.S3FileSystem,
    bucket: str,
    specs: Sequence[TableSpec],
) -> WarehouseLoad:
    """Догружает в raw все зафиксированные файлы, которых там ещё нет."""
    log = get_logger()
    # Время — в UTC (CLAUDE.md): иначе timestamptz показывается и
    # сравнивается в зоне машины, и результат зависит от того, где запущен.
    con.execute("set TimeZone = 'UTC'")
    ensure_tables(con, specs)
    by_table = {(s.source, s.table): s for s in specs}
    loaded = {row[0] for row in con.execute(f"select object_key from {_LOADED}").fetchall()}
    result = WarehouseLoad()

    for entry in committed_manifest(meta, sorted({s.source for s in specs})):
        spec = by_table.get((entry.source, entry.table))
        if spec is None:
            continue  # таблица источника не в выбранном наборе
        if entry.object_key in loaded:
            result.skipped_files += 1
            continue

        written = WrittenFile(entry.object_key, entry.row_count, entry.bytes, entry.sha256)
        table = read_back(lake, bucket, written, entry.table)  # размер и sha256
        if not table.schema.equals(spec.arrow_schema()):
            # Реестр изменился после записи файла: молча вставить по именам
            # значило бы склеить разные контракты в одной таблице.
            raise SchemaMismatchError(
                spec.table,
                column="*",
                expected=str(spec.arrow_schema()),
                actual=f"{entry.object_key}: {table.schema}",
            )

        target = raw_table(spec)
        con.execute("begin")
        try:
            con.register("_file", table)
            con.execute(
                f"insert into {target} by name select *, "
                "?::timestamptz as _loaded_at, ? as _source_file, ?::uuid as _run_id from _file",
                [entry.committed_at, entry.object_key, str(entry.run_id)],
            )
            inserted = con.execute(
                f"select count(*) from {target} where _source_file = ?", [entry.object_key]
            ).fetchone()
            if inserted is None or inserted[0] != entry.row_count:
                raise VerificationError(
                    spec.table,
                    source={"object": entry.object_key, "rows": entry.row_count},
                    lake={"object": entry.object_key, "rows": inserted[0] if inserted else None},
                )
            con.execute(
                f"insert into {_LOADED} "
                "(object_key, run_id, source, table_name, row_count, sha256) "
                "values (?, ?::uuid, ?, ?, ?, ?)",
                [
                    entry.object_key,
                    str(entry.run_id),
                    entry.source,
                    entry.table,
                    entry.row_count,
                    entry.sha256,
                ],
            )
            con.execute("commit")
        except BaseException:
            con.execute("rollback")
            raise
        finally:
            con.unregister("_file")

        stats = result.tables.setdefault(f"{spec.source}__{spec.table}", TableLoad())
        stats.files += 1
        stats.rows += entry.row_count
        log.info(
            "warehouse_file_loaded", table=target, object=entry.object_key, rows=entry.row_count
        )

    return result
