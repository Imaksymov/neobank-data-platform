"""Реестр таблиц загрузчика: чтение ingestion/tables.toml.

Каждая запись проходит через TableSpec, поэтому все инварианты модели
действуют и здесь, а extra="forbid" превращает опечатку в ключе TOML
(nulable вместо nullable) в ошибку при старте, а не в молча
проигнорированный параметр.
"""

import tomllib
from pathlib import Path
from typing import Final

from pydantic import ValidationError

from ingestion.errors import ConfigError
from ingestion.models import TableSpec

REGISTRY_PATH: Final[Path] = Path(__file__).with_name("tables.toml")


def load_registry(path: Path = REGISTRY_PATH) -> tuple[TableSpec, ...]:
    """Читает и проверяет реестр. Любая проблема — ConfigError при старте."""
    try:
        raw = tomllib.loads(path.read_text(encoding="utf-8"))
    except (OSError, tomllib.TOMLDecodeError) as exc:
        message = f"реестр {path} не прочитан: {exc}"
        raise ConfigError(message) from exc

    entries = raw.get("tables")
    if not isinstance(entries, list) or not entries:
        message = f"в реестре {path} нет ни одной таблицы"
        raise ConfigError(message)

    specs: list[TableSpec] = []
    for index, entry in enumerate(entries, start=1):
        try:
            specs.append(TableSpec.model_validate(entry))
        except ValidationError as exc:
            message = f"{path}, таблица №{index}: {exc}"
            raise ConfigError(message) from exc

    keys = [(s.source, s.table) for s in specs]
    duplicates = sorted({k for k in keys if keys.count(k) > 1})
    if duplicates:
        message = f"в реестре {path} таблицы повторяются: {duplicates}"
        raise ConfigError(message)

    return tuple(specs)
