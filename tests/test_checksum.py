"""lake_checksum: сторона озера в сверке. Без базы и MinIO."""

from datetime import date
from decimal import Decimal

import pyarrow as pa

from ingestion.checksum import lake_checksum
from ingestion.models import ColumnType, TableSpec
from ingestion.registry import load_registry


def spec(table: str) -> TableSpec:
    return next(s for s in load_registry() if s.table == table)


_SAMPLE: dict[ColumnType, object] = {
    ColumnType.INT32: 1,
    ColumnType.INT64: 1,
    ColumnType.DATE: date(2020, 1, 1),
    ColumnType.STRING: "x",
    ColumnType.DECIMAL: Decimal(1),
}


def sample_row(table: TableSpec) -> dict[str, object]:
    """Строка, проходящая схему реестра: значение по типу колонки."""
    return {c.name: _SAMPLE[c.type] for c in table.columns}


def test_empty_table_sums_are_zero_with_column_scale() -> None:
    # "0.00", а не "0" и не None: в meta суммы лежат строками в jsonb, и
    # CHECK сравнивает их как текст — "0" и "0.00" для него разные.
    trans = spec("trans")
    checksum = lake_checksum(trans.arrow_schema().empty_table(), trans)
    assert checksum.row_count == 0
    assert {k: str(v) for k, v in checksum.sums.items()} == {"amount": "0.00", "balance": "0.00"}
    assert (checksum.min_date, checksum.max_date) == (None, None)


def test_table_without_money_and_watermark() -> None:
    district = spec("district")
    table = pa.Table.from_pylist([sample_row(district)], schema=district.arrow_schema())
    checksum = lake_checksum(table, district)
    assert checksum.row_count == 1
    assert checksum.sums == {}
    assert (checksum.min_date, checksum.max_date) == (None, None)


def test_trans_sums_and_dates() -> None:
    trans = spec("trans")
    rows = [
        (1, date(2021, 3, 1), Decimal("0.01"), Decimal("-0.01")),
        (2, date(2020, 1, 5), Decimal("9999999999.99"), Decimal("10.00")),
    ]
    table = pa.Table.from_pylist(
        [
            {"trans_id": i, "account_id": 1, "date": d, "type": "PRIJEM", "amount": a, "balance": b}
            for i, d, a, b in rows
        ],
        schema=trans.arrow_schema(),
    )
    checksum = lake_checksum(table, trans)
    assert checksum.row_count == 2
    assert checksum.sums == {"amount": Decimal("10000000000.00"), "balance": Decimal("9.99")}
    assert (checksum.min_date, checksum.max_date) == (date(2020, 1, 5), date(2021, 3, 1))
