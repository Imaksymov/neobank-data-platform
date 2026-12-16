"""Запись частей Parquet в озеро и чтение их обратно для сверки.

Раскладка — спецификация, раздел 4:
    raw/<source>/<table>/load_date=<UTC-дата>/run_id=<uuid>/part-NNNNN.parquet

Каждая часть собирается в памяти целиком (чанк — несколько мегабайт),
и sha256 считается ровно по тем байтам, что уходят в MinIO. ETag для
сверки не годится: pyarrow пишет multipart-загрузкой, а у неё ETag —
хэш хэшей частей, а не хэш файла.

Обратное чтение проверяет обе вещи сразу: байты в хранилище те же
(sha256), и они декодируются в те же данные (контрольные суммы
считаются по прочитанной таблице, а не по батчам в памяти).
"""

import hashlib
from dataclasses import dataclass
from datetime import date
from typing import Final
from uuid import UUID

import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import fs

from ingestion.errors import (
    ConfigError,
    IngestionError,
    StorageUnavailableError,
    VerificationError,
)


def _storage_error(action: str, path: str, exc: OSError) -> IngestionError:
    """Отказ в доступе — конфигурация, а не временный сбой: повтор отказывал
    бы вечно, только медленнее. pyarrow не даёт кода ошибки, только текст."""
    message = f"{action} {path} не удалось: {exc}"
    if "ACCESS_DENIED" in str(exc):
        return ConfigError(message)
    return StorageUnavailableError(message)


# Обоснование кодека — бенчмарк недели 4 (benchmarks/).
COMPRESSION: Final = "zstd"  # Final без типа: mypy выводит Literal["zstd"]


@dataclass(frozen=True)
class WrittenFile:
    """Объект, подтверждённый хранилищем. Строка манифеста meta.ingestion_file."""

    object_key: str  # без имени бакета, как в манифесте
    row_count: int
    bytes: int
    sha256: str


def object_key(source: str, table: str, load_date: date, run_id: UUID, part: int) -> str:
    """load_date — дата начала запуска в UTC: местное время около полуночи
    положило бы запуск не в ту партицию (спецификация, раздел 4)."""
    partition = f"load_date={load_date.isoformat()}/run_id={run_id}"
    return f"{source}/{table}/{partition}/part-{part:05d}.parquet"


def to_parquet_bytes(batch: pa.RecordBatch) -> bytes:
    """Один батч — один файл и одна row group: чанк и есть единица чтения."""
    sink = pa.BufferOutputStream()
    pq.write_table(pa.Table.from_batches([batch]), sink, compression=COMPRESSION)
    return sink.getvalue().to_pybytes()


def write_part(lake: fs.S3FileSystem, bucket: str, key: str, batch: pa.RecordBatch) -> WrittenFile:
    """PUT части. Возврат из функции = объект подтверждён хранилищем."""
    data = to_parquet_bytes(batch)
    try:
        # close() в выходе из with завершает multipart-загрузку и ждёт ответа
        # MinIO: до него объекта для читателей не существует.
        with lake.open_output_stream(f"{bucket}/{key}") as out:
            out.write(data)
    except OSError as exc:
        raise _storage_error("запись", f"{bucket}/{key}", exc) from exc
    return WrittenFile(
        object_key=key,
        row_count=batch.num_rows,
        bytes=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
    )


def read_back(lake: fs.S3FileSystem, bucket: str, written: WrittenFile, table: str) -> pa.Table:
    """Читает объект из хранилища и сверяет байты с записанными.

    Несовпадение sha256 или размера — не временный сбой, а провал сверки:
    VerificationError, фатальная, с обеими сторонами для разбора.
    """
    path = f"{bucket}/{written.object_key}"
    try:
        with lake.open_input_stream(path) as src:
            data = src.read()
    except OSError as exc:
        raise _storage_error("чтение", path, exc) from exc
    digest = hashlib.sha256(data).hexdigest()
    if len(data) != written.bytes or digest != written.sha256:
        raise VerificationError(
            table,
            source={"object": path, "bytes": written.bytes, "sha256": written.sha256},
            lake={"object": path, "bytes": len(data), "sha256": digest},
        )
    return pq.read_table(pa.BufferReader(data))
