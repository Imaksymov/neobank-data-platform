"""rows_to_batch: строки курсора → RecordBatch строго по схеме. Без базы."""

from decimal import Decimal
from typing import Any

import pyarrow as pa
import pytest

from ingestion.errors import SchemaMismatchError
from ingestion.extract import rows_to_batch

# Аннотация в кавычках: без неё mypy выводит list[object], а без кавычек
# pa.Field[Any] вычисляется при импорте и падает (AF-006).
_FIELDS: "list[pa.Field[Any]]" = [
    pa.field("id", pa.int32(), nullable=False),
    pa.field("amount", pa.decimal128(12, 2), nullable=False),
    pa.field("note", pa.string(), nullable=True),
]
SCHEMA = pa.schema(_FIELDS)


def test_money_stays_exact() -> None:
    # Урок недели 4: через float 12.60 превращалось в 12.5999…
    batch = rows_to_batch([(1, Decimal("12.60"), None)], SCHEMA, "t")
    assert batch.schema.equals(SCHEMA)
    assert batch.column("amount").to_pylist() == [Decimal("12.60")]
    assert str(batch.column("amount")[0]) == "12.60"


def test_extra_scale_is_rejected_not_rounded() -> None:
    # Ни 12.60, ни 12.61: молчаливое округление денег — порча данных.
    with pytest.raises(SchemaMismatchError, match=r"t\.amount: в реестре decimal128\(12, 2\)"):
        rows_to_batch([(1, Decimal("12.605"), None)], SCHEMA, "t")


def test_int32_overflow_is_rejected() -> None:
    with pytest.raises(SchemaMismatchError, match=r"t\.id: в реестре int32"):
        rows_to_batch([(2**31, Decimal("1.00"), None)], SCHEMA, "t")


def test_null_in_not_null_column_is_rejected() -> None:
    # pyarrow сам nullable=False при сборке батча не проверяет.
    rows = [(1, Decimal("1.00"), None), (2, None, None)]
    with pytest.raises(
        SchemaMismatchError, match=r"t\.amount: в реестре not null, в источнике 1 null"
    ):
        rows_to_batch(rows, SCHEMA, "t")


def test_null_in_nullable_column_is_fine() -> None:
    batch = rows_to_batch([(1, Decimal("1.00"), None)], SCHEMA, "t")
    assert batch.column("note").null_count == 1
