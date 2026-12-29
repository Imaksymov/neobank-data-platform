"""Чтение зафиксированного набора озера — по манифесту, а не листингом.

Листинг бакета показал бы и сирот: объекты неуспешных запусков, в том
числе убитых между записью и фиксацией. Читатель видит только файлы
запусков succeeded, где и сама таблица succeeded (спецификация,
разделы 3 и 5; неделя 8 читает озеро так же).

Один ключ может лежать в нескольких запусках — lookback и повторные
полные загрузки дописывают, а не перезаписывают (раздел 4).
Дедупликация — работа staging; здесь набор читается как есть.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

from ingestion.models import TableSpec


def committed_files(conn: psycopg.Connection, source: str, table: str) -> list[str]:
    """Ключи объектов, видимых читателю, в порядке фиксации запусков."""
    rows = conn.execute(
        "select f.object_key "
        "from meta.ingestion_file as f "
        "inner join meta.ingestion_run as r on f.run_id = r.run_id "
        "inner join meta.ingestion_table_load as tl "
        "on f.run_id = tl.run_id and f.table_name = tl.table_name "
        "where r.source_name = %s and f.table_name = %s "
        "and r.status = 'succeeded' and tl.status = 'succeeded' "
        "order by r.finished_at, f.object_key",
        (source, table),
    ).fetchall()
    return [r[0] for r in rows]


def read_committed(
    lake: fs.S3FileSystem,
    bucket: str,
    spec: TableSpec,
    keys: Sequence[str],
    columns: Sequence[str] | None = None,
) -> pa.Table:
    """Файлы набора одной таблицей. columns — только нужные колонки:
    Parquet прочитает лишь их column chunks."""
    names = list(columns) if columns is not None else [c.name for c in spec.columns]
    schema = pa.schema([spec.arrow_schema().field(n) for n in names])
    if not keys:
        return schema.empty_table()
    return pa.concat_tables(
        pq.read_table(f"{bucket}/{key}", filesystem=lake, columns=names, schema=schema)
        for key in keys
    )


@dataclass(frozen=True)
class ManifestEntry:
    """Файл зафиксированного набора со всем, что нужно его потребителю."""

    object_key: str
    run_id: UUID
    source: str
    table: str
    committed_at: datetime  # момент фиксации запуска — _loaded_at в хранилище
    row_count: int
    bytes: int
    sha256: str


def committed_manifest(conn: psycopg.Connection, sources: Sequence[str]) -> list[ManifestEntry]:
    """Манифест успешных запусков источников, в порядке фиксации."""
    rows = conn.execute(
        "select f.object_key, f.run_id, r.source_name, f.table_name, r.finished_at, "
        "f.row_count, f.bytes, f.sha256 "
        "from meta.ingestion_file as f "
        "inner join meta.ingestion_run as r on f.run_id = r.run_id "
        "inner join meta.ingestion_table_load as tl "
        "on f.run_id = tl.run_id and f.table_name = tl.table_name "
        "where r.source_name = any(%s) "
        "and r.status = 'succeeded' and tl.status = 'succeeded' "
        "order by r.finished_at, f.object_key",
        (list(sources),),
    ).fetchall()
    return [ManifestEntry(*row) for row in rows]
