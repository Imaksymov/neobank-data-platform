"""Запись части Parquet: ключ объекта и round-trip в памяти. Без MinIO."""

import io
from datetime import date
from decimal import Decimal
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.registry import load_registry
from ingestion.writer import object_key, to_parquet_bytes

RUN_ID = UUID("0193a5b0-0000-7000-8000-000000000001")

# Граничные значения decimal(12, 2): копейка в обе стороны и максимум типа.
EDGE_AMOUNTS = [Decimal("0.01"), Decimal("-0.01"), Decimal("9999999999.99")]


def test_object_key_layout() -> None:
    key = object_key("berka", "trans", date(2026, 12, 15), RUN_ID, 3)
    assert key == f"berka/trans/load_date=2026-12-15/run_id={RUN_ID}/part-00003.parquet"


def test_parquet_round_trip_is_exact() -> None:
    trans = next(s for s in load_registry() if s.table == "trans")
    rows = [
        {
            "trans_id": i,
            "account_id": 1,
            "date": date(2020, 1, 1),
            "type": "PRIJEM",
            "amount": a,
            "balance": a,
        }
        for i, a in enumerate(EDGE_AMOUNTS, start=1)
    ]
    batch = pa.RecordBatch.from_pylist(rows, schema=trans.arrow_schema())

    data = to_parquet_bytes(batch)
    back = pq.read_table(io.BytesIO(data))

    # equals сверяет и типы, и nullable: not null пережил запись.
    assert back.schema.equals(trans.arrow_schema())
    assert back.column("amount").to_pylist() == EDGE_AMOUNTS
    assert [str(v) for v in back.column("amount").to_pylist()] == ["0.01", "-0.01", "9999999999.99"]

    meta = pq.ParquetFile(io.BytesIO(data)).metadata
    assert meta.num_row_groups == 1
    assert meta.row_group(0).column(0).compression == "ZSTD"
