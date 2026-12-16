"""Сверка источника и озера по датам (спецификация, раздел 9).

Инкремент с lookback ловит опоздания в пределах lookback. Строку, которая
опоздала сильнее, он не увидит никогда: её дата уже за водяным знаком.
Это документированное ограничение, а страховка от него — эта сверка:
для каждой даты по водяной знак включительно сравнивается число
различных ключей в источнике и в зафиксированном наборе озера.

Даты после водяного знака не сверяются: их ещё не загружали.

Сторона озера — по манифесту успешных запусков и с дедупликацией по
ключу: lookback кладёт одни и те же строки в несколько запусков, и без
дедупликации каждая перечитанная дата выглядела бы «лишней».
"""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date

import polars as pl
import psycopg
from psycopg import sql
from pyarrow import fs

from ingestion.committed import committed_files, read_committed
from ingestion.extract import snapshot, window_filter
from ingestion.models import TableSpec, Window


@dataclass(frozen=True)
class DateMismatch:
    day: date
    source_keys: int
    lake_keys: int


def compare_counts(source: Mapping[date, int], lake: Mapping[date, int]) -> list[DateMismatch]:
    """Даты, где число ключей различается. Отсутствие даты — ноль."""
    days = sorted(source.keys() | lake.keys())
    return [
        DateMismatch(day, source.get(day, 0), lake.get(day, 0))
        for day in days
        if source.get(day, 0) != lake.get(day, 0)
    ]


def source_counts(
    conn: psycopg.Connection, db_schema: str, spec: TableSpec, window: Window
) -> dict[date, int]:
    """Ключей на дату в источнике. Ключ первичный — count(*) и есть их число."""
    assert spec.watermark_column is not None
    column = sql.Identifier(spec.watermark_column)
    query = sql.SQL("select {col}, count(*) from {table} where {window} group by {col}").format(
        col=column,
        table=sql.Identifier(db_schema, spec.table),
        window=window_filter(spec, window),
    )
    with snapshot(conn):
        return {day: n for day, n in conn.execute(query).fetchall()}


def lake_counts(
    meta: psycopg.Connection,
    lake: fs.S3FileSystem,
    bucket: str,
    spec: TableSpec,
    window: Window,
) -> dict[date, int]:
    """Различных ключей на дату в зафиксированном наборе.

    Один ключ в нескольких запусках — дубль от lookback; учитывается
    последняя зафиксированная версия строки, как сделает staging.
    """
    assert spec.watermark_column is not None
    keys = committed_files(meta, spec.source, spec.table)
    columns = [*spec.primary_key, spec.watermark_column]
    frame = pl.from_arrow(read_committed(lake, bucket, spec, keys, columns))
    assert isinstance(frame, pl.DataFrame)
    day = pl.col(spec.watermark_column)
    if window.start is not None:
        frame = frame.filter(day >= window.start)
    if window.end is not None:
        frame = frame.filter(day <= window.end)
    latest = frame.unique(subset=list(spec.primary_key), keep="last", maintain_order=True)
    counts = latest.group_by(spec.watermark_column).len()
    return dict(zip(counts[spec.watermark_column].to_list(), counts["len"].to_list(), strict=True))
