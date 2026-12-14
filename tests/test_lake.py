"""open_lake: разбор MINIO_ENDPOINT. Без сети — конструктор не подключается."""

import pytest
from pyarrow import fs

from ingestion.config import LakeSettings
from ingestion.errors import ConfigError
from ingestion.lake import open_lake


@pytest.mark.parametrize(
    "endpoint",
    ["localhost:9000", "ftp://localhost:9000", "http://"],
    ids=["no-scheme", "wrong-scheme", "no-host"],
)
def test_bad_endpoint_fails_at_startup(monkeypatch: pytest.MonkeyPatch, endpoint: str) -> None:
    # Без схемы urlsplit кладёт "localhost" в scheme — ошибка была бы
    # непонятной уже при первом запросе, а не при старте.
    monkeypatch.setenv("MINIO_ENDPOINT", endpoint)
    with pytest.raises(ConfigError, match="URL вида http://host:port"):
        open_lake(LakeSettings())


@pytest.mark.parametrize("endpoint", ["http://localhost:9000", "https://s3.example.com"])
def test_good_endpoint_gives_filesystem(monkeypatch: pytest.MonkeyPatch, endpoint: str) -> None:
    monkeypatch.setenv("MINIO_ENDPOINT", endpoint)
    assert isinstance(open_lake(LakeSettings()), fs.S3FileSystem)
