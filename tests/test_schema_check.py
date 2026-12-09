"""Сверка схемы без базы: чистая функция compare.

Приём: «идеальный источник» строится из самого реестра — колонки, которые
заведомо совпадают, — и каждый тест меняет ровно одну вещь. Упавший тест
тогда указывает на причину однозначно.
"""

import re

import pytest

from ingestion.errors import SchemaMismatchError
from ingestion.models import ColumnSpec, ColumnType, LoadMode, TableSpec
from ingestion.registry import load_registry
from ingestion.schema_check import SourceColumn, compare, expected_pg_type


@pytest.fixture
def trans() -> TableSpec:
    return next(s for s in load_registry() if s.table == "trans")


def matching_source(spec: TableSpec) -> list[SourceColumn]:
    return [SourceColumn(c.name, expected_pg_type(c), c.nullable) for c in spec.columns]


def replace(cols: list[SourceColumn], name: str, **change: object) -> list[SourceColumn]:
    out = []
    for c in cols:
        if c.name == name:
            pg_type = str(change.get("pg_type", c.pg_type))
            nullable = bool(change.get("nullable", c.nullable))
            c = SourceColumn(c.name, pg_type, nullable)
        out.append(c)
    return out


def test_matching_source_passes(trans: TableSpec) -> None:
    compare(trans, matching_source(trans))


@pytest.mark.parametrize(
    ("column", "pg_type"),
    [
        ("amount", "numeric(14,2)"),  # источник расширил точность
        ("amount", "double precision"),  # деньги стали float в источнике
        ("trans_id", "bigint"),  # int4 -> int8
        ("date", "timestamp with time zone"),
    ],
    ids=["wider-decimal", "money-became-float", "int-widened", "date-became-timestamp"],
)
def test_type_change_in_source_is_caught(trans: TableSpec, column: str, pg_type: str) -> None:
    # match= — регулярное выражение: скобки в numeric(14,2) были бы группой,
    # и шаблон искал бы numeric14,2. Подставляемые литералы экранируются.
    source = replace(matching_source(trans), column, pg_type=pg_type)
    with pytest.raises(
        SchemaMismatchError,
        match=rf"{re.escape(column)}: в реестре .*, в источнике {re.escape(pg_type)}",
    ):
        compare(trans, source)


def test_nullability_change_is_caught(trans: TableSpec) -> None:
    # источник начал допускать NULL в колонке, которая в договоре not null
    source = replace(matching_source(trans), "amount", nullable=True)
    with pytest.raises(SchemaMismatchError, match="в реестре not null, в источнике null"):
        compare(trans, source)


def test_harmless_nullability_difference_is_still_caught(trans: TableSpec) -> None:
    # Безвредное направление (источник строже договора) — тоже ошибка:
    # договор точный, иначе реестр незаметно перестаёт описывать источник.
    source = replace(matching_source(trans), "operation", nullable=False)
    with pytest.raises(SchemaMismatchError, match="в реестре null, в источнике not null"):
        compare(trans, source)


def test_dropped_column_is_caught(trans: TableSpec) -> None:
    source = [c for c in matching_source(trans) if c.name != "balance"]
    with pytest.raises(SchemaMismatchError, match=r"balance: .* в источнике колонки нет"):
        compare(trans, source)


def test_new_column_in_source_is_caught(trans: TableSpec) -> None:
    # Иначе новая колонка молча не доезжала бы до озера.
    source = [*matching_source(trans), SourceColumn("fee", "numeric(12,2)", True)]
    with pytest.raises(SchemaMismatchError, match="fee: в реестре колонки нет"):
        compare(trans, source)


@pytest.mark.parametrize("pg_type", ["text", "character(2)", "character varying(40)"])
def test_any_string_type_matches_string_column(pg_type: str) -> None:
    # char(n) и varchar(n) — строки любой длины в Arrow; длина не сверяется
    spec = TableSpec(
        source="berka",
        table="t",
        mode=LoadMode.FULL,
        columns=(ColumnSpec(name="s", type=ColumnType.STRING, nullable=False),),
        primary_key=("s",),
    )
    compare(spec, [SourceColumn("s", pg_type, False)])


@pytest.mark.parametrize(
    ("column", "pg_type"),
    [
        (ColumnSpec(name="x", type=ColumnType.INT32), "integer"),
        (ColumnSpec(name="x", type=ColumnType.INT64), "bigint"),
        (ColumnSpec(name="x", type=ColumnType.DATE), "date"),
        (ColumnSpec(name="x", type=ColumnType.DECIMAL, precision=5, scale=1), "numeric(5,1)"),
    ],
    ids=["int32", "int64", "date", "decimal"],
)
def test_expected_pg_type(column: ColumnSpec, pg_type: str) -> None:
    assert expected_pg_type(column) == pg_type
