"""Контрольные суммы двух сторон сверки (спецификация, разделы 2 и 3).

Источник считает Postgres — SQL-запросом в том же снимке, что и
извлечение. Озеро считает pyarrow — по файлам, прочитанным обратно из
MinIO. Совпасть они обязаны до копейки.

Состав: число строк, сумма каждой денежной колонки, min/max колонки
водяного знака (у таблиц без него — None).

Суммы приводятся к масштабу колонки с обеих сторон, включая пустой
набор (0.00, а не NULL и не 0). В meta они лежат в jsonb строками, а CHECK
ingestion_table_load_success_check сравнивает jsonb: для него "0" и
"0.00" — разные значения, хотя Decimal считает их равными.
"""

from collections.abc import Iterable, Mapping
from datetime import date
from decimal import Decimal
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
from psycopg import sql

from ingestion.extract import window_filter
from ingestion.models import Checksum, TableSpec, Window


def _quantize(value: Decimal | None, scale: int) -> Decimal:
    return (value or Decimal(0)).quantize(Decimal(1).scaleb(-scale))


def _scales(spec: TableSpec) -> dict[str, int]:
    by_name = {c.name: c for c in spec.columns}
    scales: dict[str, int] = {}
    for name in spec.money_columns:
        scale = by_name[name].scale
        assert scale is not None  # TableSpec: денежная колонка — decimal
        scales[name] = scale
    return scales


def source_checksum(
    conn: psycopg.Connection, db_schema: str, spec: TableSpec, window: Window
) -> Checksum:
    """Посчитано Postgres. Вызывать внутри того же snapshot, что и извлечение."""
    scales = _scales(spec)
    wm = spec.watermark_column
    parts: list[sql.Composable] = [sql.SQL("count(*)")]
    parts += [sql.SQL("sum({})").format(sql.Identifier(m)) for m in scales]
    if wm is not None:
        parts += [
            sql.SQL("min({})").format(sql.Identifier(wm)),
            sql.SQL("max({})").format(sql.Identifier(wm)),
        ]
    query = sql.SQL("select {} from {} where {}").format(
        sql.SQL(", ").join(parts),
        sql.Identifier(db_schema, spec.table),
        window_filter(spec, window),
    )
    row = conn.execute(query).fetchone()
    assert row is not None  # агрегат без group by всегда возвращает строку
    sums = {m: _quantize(row[1 + i], s) for i, (m, s) in enumerate(scales.items())}
    dates = row[1 + len(scales) :] if wm is not None else (None, None)
    return Checksum(row_count=row[0], sums=sums, min_date=dates[0], max_date=dates[1])


def lake_checksum(table: pa.Table, spec: TableSpec) -> Checksum:
    """Посчитано pyarrow по данным, прочитанным из озера."""
    sums = {m: _quantize(pc.sum(table.column(m)).as_py(), s) for m, s in _scales(spec).items()}
    min_date = max_date = None
    if spec.watermark_column is not None and table.num_rows:
        column = table.column(spec.watermark_column)
        min_date, max_date = pc.min(column).as_py(), pc.max(column).as_py()
    return Checksum(row_count=table.num_rows, sums=sums, min_date=min_date, max_date=max_date)


def merge_checksums(spec: TableSpec, parts: Iterable[Checksum]) -> Checksum:
    """Сумма по частям — та же, что по таблице целиком.

    Позволяет сверять файлы по одному: склеить все части trans в одну
    таблицу значило бы держать её в памяти целиком, ради чего и нужны
    чанки. Пустой набор частей — контрольная сумма пустой таблицы.
    """
    total = lake_checksum(spec.arrow_schema().empty_table(), spec)
    rows, sums = total.row_count, dict(total.sums)
    min_dates: list[date] = []
    max_dates: list[date] = []
    for part in parts:
        rows += part.row_count
        for name, value in part.sums.items():
            sums[name] += value
        if part.min_date is not None and part.max_date is not None:
            min_dates.append(part.min_date)
            max_dates.append(part.max_date)
    return Checksum(
        row_count=rows,
        sums=sums,
        min_date=min(min_dates, default=None),
        max_date=max(max_dates, default=None),
    )


def records_checksum(spec: TableSpec, records: Iterable[Mapping[str, Any]]) -> Checksum:
    """Сторона источника для API: по провалидированным записям ответа.

    Считается обычной арифметикой Decimal, независимо от Arrow: сверка с
    файлами ловит и ошибку преобразования в Arrow, и ошибку записи.
    """
    scales = _scales(spec)
    rows = 0
    sums = dict.fromkeys(scales, Decimal(0))
    days: list[date] = []
    for record in records:
        rows += 1
        for name in scales:
            sums[name] += record[name]
        if spec.watermark_column is not None:
            days.append(record[spec.watermark_column])
    return Checksum(
        row_count=rows,
        sums={name: _quantize(value, scales[name]) for name, value in sums.items()},
        min_date=min(days, default=None),
        max_date=max(days, default=None),
    )
