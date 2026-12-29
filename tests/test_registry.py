"""Реестр таблиц: настоящий файл и испорченные варианты."""

from pathlib import Path

import pytest

from ingestion.errors import ConfigError
from ingestion.models import ColumnType, LoadMode
from ingestion.registry import load_registry

_MINIMAL = """
[[tables]]
source = "berka"
table = "x"
mode = "full"
primary_key = ["id"]
columns = [{{ name = "id", type = "int32", {extra} }}]
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "tables.toml"
    path.write_text(text, encoding="utf-8")
    return path


# --- настоящий реестр -----------------------------------------------------


def test_real_registry_loads() -> None:
    specs = load_registry()
    assert [(s.source, s.table) for s in specs] == [
        ("berka", "district"),
        ("berka", "client"),
        ("berka", "account"),
        ("berka", "disp"),
        ("berka", "card"),
        ("berka", "loan"),
        ("berka", "order"),
        ("berka", "trans"),
        ("nbu", "exchange_rates"),
        ("nbu", "key_rates"),
    ]
    assert sum(len(s.columns) for s in specs if s.source == "berka") == 54


def test_real_registry_has_no_pii() -> None:
    # Спецификация, раздел 13: персональные данные в озеро не грузятся.
    assert "client_pii" not in {s.table for s in load_registry()}


def test_only_trans_is_incremental_in_berka() -> None:
    modes = {s.table: s.mode for s in load_registry() if s.source == "berka"}
    assert [t for t, m in modes.items() if m is LoadMode.INCREMENTAL] == ["trans"]


def test_api_tables_are_incremental_by_date() -> None:
    # У API нет «всей таблицы»: окно — диапазон дат (спецификация, раздел 16).
    for spec in load_registry():
        if spec.source == "nbu":
            assert spec.mode is LoadMode.INCREMENTAL
            assert spec.watermark_column is not None


def test_money_is_never_float_in_registry() -> None:
    # Урок недели 4: суммируемые колонки — только decimal; деньги berka —
    # decimal(12,2), как в источнике.
    for spec in load_registry():
        by_name = {c.name: c for c in spec.columns}
        for name in spec.money_columns:
            column = by_name[name]
            assert column.type is ColumnType.DECIMAL
            if spec.source == "berka":
                assert (column.precision, column.scale) == (12, 2)


# --- испорченные варианты -------------------------------------------------


def test_typo_in_key_fails_at_startup(tmp_path: Path) -> None:
    # extra="forbid": опечатка — ошибка, а не молча проигнорированный ключ
    path = write(tmp_path, _MINIMAL.format(extra="nulable = false"))
    with pytest.raises(ConfigError, match="nulable"):
        load_registry(path)


def test_broken_toml_fails(tmp_path: Path) -> None:
    path = write(tmp_path, "[[tables]\nsource = ")
    with pytest.raises(ConfigError, match="не прочитан"):
        load_registry(path)


def test_empty_registry_fails(tmp_path: Path) -> None:
    path = write(tmp_path, "# ни одной таблицы\n")
    with pytest.raises(ConfigError, match="нет ни одной таблицы"):
        load_registry(path)


def test_missing_file_fails(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="не прочитан"):
        load_registry(tmp_path / "nope.toml")


def test_duplicate_tables_fail(tmp_path: Path) -> None:
    one = _MINIMAL.format(extra="nullable = false")
    path = write(tmp_path, one + one)
    with pytest.raises(ConfigError, match="повторяются"):
        load_registry(path)
