"""Права загрузчика в озере: политика raw-writer из minio-init.

Ручная проверка разовая; эти тесты ловят момент, когда политику
расширят «для удобства» (s3:* вместо явного списка действий).
Клиент — тот же pyarrow.fs, которым загрузчик пишет Parquet.
"""

import pytest
from pyarrow import fs

pytestmark = pytest.mark.integration

_PAYLOAD = b"\x00\x01 neobank probe \xff"


def test_loader_writes_and_reads_back_in_raw(
    loader_lake: fs.S3FileSystem, lake_prefix: str
) -> None:
    path = f"{lake_prefix}/probe.bin"
    with loader_lake.open_output_stream(path) as out:
        out.write(_PAYLOAD)
    with loader_lake.open_input_stream(path) as src:
        assert src.read() == _PAYLOAD


def test_loader_cannot_delete_in_raw(loader_lake: fs.S3FileSystem, lake_prefix: str) -> None:
    # Озеро только дополняется (спецификация, раздел 4).
    path = f"{lake_prefix}/probe.bin"
    with loader_lake.open_output_stream(path) as out:
        out.write(_PAYLOAD)
    with pytest.raises(OSError, match="ACCESS_DENIED"):
        loader_lake.delete_file(path)
    assert loader_lake.get_file_info(path).type == fs.FileType.File


@pytest.mark.parametrize("bucket", ["staging", "curated"])
def test_loader_cannot_write_outside_raw(loader_lake: fs.S3FileSystem, bucket: str) -> None:
    # Объект не создаётся вовсе — уборка не нужна.
    with (
        pytest.raises(OSError, match="ACCESS_DENIED"),
        loader_lake.open_output_stream(f"{bucket}/_test_probe.bin") as out,
    ):
        out.write(_PAYLOAD)
