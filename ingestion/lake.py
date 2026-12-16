"""Подключение к озеру (MinIO) через pyarrow.fs.

Один клиент на всё: им пишется Parquet, им же читается обратно для
сверки. Права определяет пользователь из LakeSettings — у загрузчика это
политика raw-writer (спецификация, раздел 13).
"""

from typing import Final, Literal
from urllib.parse import urlsplit

from pyarrow import fs

from ingestion.config import LakeSettings
from ingestion.errors import ConfigError

# MinIO регион не проверяет, но подпись запроса (SigV4) его включает. Без
# явного значения AWS SDK ищет регион в окружении, профиле ~/.aws и
# метаданных EC2 — загрузчик не должен зависеть от чужих настроек машины.
_REGION: Final[str] = "us-east-1"

# Словарь, а не проверка `in`: он же сужает str до Literal для pyarrow.
_SCHEMES: Final[dict[str, Literal["http", "https"]]] = {"http": "http", "https": "https"}


def open_lake(settings: LakeSettings) -> fs.S3FileSystem:
    """S3FileSystem для MinIO. Endpoint — URL вида http://host:port."""
    url = urlsplit(settings.endpoint)
    scheme = _SCHEMES.get(url.scheme)
    if scheme is None or not url.netloc:
        message = (
            f"MINIO_ENDPOINT должен быть URL вида http://host:port, получено {settings.endpoint!r}"
        )
        raise ConfigError(message)
    return fs.S3FileSystem(
        access_key=settings.access_key,
        secret_key=settings.secret_key.get_secret_value(),
        endpoint_override=url.netloc,
        scheme=scheme,
        region=_REGION,
        # Бакеты создаёт minio-init, не загрузчик. Явно, хотя это и умолчания.
        allow_bucket_creation=False,
        allow_bucket_deletion=False,
    )
