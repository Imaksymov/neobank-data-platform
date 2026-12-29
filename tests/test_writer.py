"""Запись части Parquet: ключ объекта, round-trip и повторы. Без MinIO."""

import hashlib
import io
from datetime import date
from decimal import Decimal
from typing import cast
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyarrow import fs
from structlog.testing import capture_logs

from ingestion.errors import ConfigError, StorageUnavailableError
from ingestion.registry import load_registry
from ingestion.writer import WrittenFile, object_key, read_back, to_parquet_bytes, write_part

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


# --- повторы операций с хранилищем (неделя 5) -------------------------------

_NETWORK = "AWS Error NETWORK_CONNECTION during CreateMultipartUpload: connection reset"
_DENIED = "AWS Error ACCESS_DENIED during CreateMultipartUpload: Access Denied"


class _Sink:
    def __init__(self) -> None:
        self.data = b""

    def __enter__(self) -> "_Sink":
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def write(self, data: bytes) -> None:
        self.data += data


class FlakyLake:
    """Хранилище, у которого первые fail операций падают с ошибкой message."""

    def __init__(self, fail: int, message: str = _NETWORK, stored: bytes = b"") -> None:
        self.fail, self.message, self.calls = fail, message, 0
        self.sink = _Sink()
        self.stored = stored

    def _maybe_fail(self) -> None:
        self.calls += 1
        if self.calls <= self.fail:
            raise OSError(self.message)

    def open_output_stream(self, _path: str) -> _Sink:
        self._maybe_fail()
        return self.sink

    def open_input_stream(self, _path: str) -> io.BytesIO:
        self._maybe_fail()
        return io.BytesIO(self.stored)


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Паузы между попытками — записываются, а не выжидаются."""
    recorded: list[float] = []
    monkeypatch.setattr("ingestion.writer._sleep", recorded.append)
    return recorded


@pytest.fixture
def batch() -> pa.RecordBatch:
    trans = next(s for s in load_registry() if s.table == "trans")
    row = {"trans_id": 1, "account_id": 1, "date": date(2020, 1, 1), "type": "PRIJEM"}
    row |= {"amount": Decimal("12.60"), "balance": Decimal("12.60")}
    return pa.RecordBatch.from_pylist([row], schema=trans.arrow_schema())


def as_lake(fake: FlakyLake) -> fs.S3FileSystem:
    return cast(fs.S3FileSystem, fake)


def test_transient_failures_are_retried_until_success(
    sleeps: list[float], batch: pa.RecordBatch
) -> None:
    lake = FlakyLake(fail=2)
    with capture_logs() as logs:
        written = write_part(as_lake(lake), "raw", "k.parquet", batch)

    assert lake.calls == 3
    assert [e["attempt"] for e in logs if e["event"] == "storage_retry"] == [1, 2]
    assert len(sleeps) == 2
    # Отправлен корректный Parquet — тот, что описан в WrittenFile.
    assert pq.read_table(io.BytesIO(lake.sink.data)).column("amount").to_pylist() == [
        Decimal("12.60")
    ]
    assert written.bytes == len(lake.sink.data)


def test_retries_are_bounded_and_back_off_exponentially(
    sleeps: list[float], batch: pa.RecordBatch
) -> None:
    lake = FlakyLake(fail=100)
    with pytest.raises(StorageUnavailableError, match="NETWORK_CONNECTION"):
        write_part(as_lake(lake), "raw", "k.parquet", batch)

    assert lake.calls == 4
    # База 0.5 → 1 → 2 секунды плюс случайная добавка до 0.5 (jitter).
    assert len(sleeps) == 3
    for pause, base in zip(sleeps, (0.5, 1.0, 2.0), strict=True):
        assert base <= pause <= base + 0.5


def test_access_denied_is_not_retried(sleeps: list[float], batch: pa.RecordBatch) -> None:
    lake = FlakyLake(fail=100, message=_DENIED)
    with pytest.raises(ConfigError, match="ACCESS_DENIED"):
        write_part(as_lake(lake), "staging", "k.parquet", batch)
    assert (lake.calls, sleeps) == (1, [])


def test_read_back_retries_get(sleeps: list[float], batch: pa.RecordBatch) -> None:
    data = to_parquet_bytes(batch)
    written = WrittenFile(
        object_key="k.parquet",
        row_count=1,
        bytes=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
    )
    lake = FlakyLake(fail=1, stored=data)
    table = read_back(as_lake(lake), "raw", written, "trans")
    assert (lake.calls, len(sleeps), table.num_rows) == (2, 1, 1)
