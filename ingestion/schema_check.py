"""Сверка схемы источника с реестром до извлечения.

Спецификация, раздел 7: если тип в источнике изменился, загрузка падает
с SchemaMismatchError, а не подстраивается молча.

Сверка читает pg_catalog, а не information_schema. information_schema
показывает только колонки, на которые у пользователя есть права, и
таблица без прав выглядела бы для загрузчика несуществующей — ошибка в
реестре (например, client_pii) дала бы сообщение, уводящее не туда.
Поэтому сначала проверяются существование таблицы и права на чтение,
и только потом колонки.

Решения о строгости — зеркало источника, в обе стороны:
- колонка в источнике, которой нет в реестре, — ошибка: иначе новая
  колонка молча не доезжала бы до озера;
- различие в nullability — ошибка в обе стороны, даже в безвредную
  (реестр допускает NULL, источник — нет): договор точный.
Порядок колонок не сверяется: извлечение выбирает колонки по имени.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final

import psycopg

from ingestion.errors import ConfigError, SchemaMismatchError
from ingestion.models import ColumnSpec, ColumnType, TableSpec

_TABLE_QUERY: Final[str] = """
select has_table_privilege(c.oid, 'SELECT')
from pg_class as c
inner join pg_namespace as n on c.relnamespace = n.oid
where n.nspname = %s and c.relname = %s and c.relkind in ('r', 'p', 'v')
"""

_COLUMNS_QUERY: Final[str] = """
select a.attname, format_type(a.atttypid, a.atttypmod), not a.attnotnull
from pg_attribute as a
inner join pg_class as c on a.attrelid = c.oid
inner join pg_namespace as n on c.relnamespace = n.oid
where n.nspname = %s and c.relname = %s and a.attnum > 0 and not a.attisdropped
order by a.attnum
"""

# char(n) и varchar(n) — строки любой длины в Arrow; длина не сверяется.
_STRING_PREFIXES: Final[tuple[str, ...]] = ("text", "character", "character varying")


@dataclass(frozen=True)
class SourceColumn:
    """Колонка так, как её описывает каталог Postgres."""

    name: str
    pg_type: str  # результат format_type: integer, numeric(12,2), character(6)…
    nullable: bool


def expected_pg_type(column: ColumnSpec) -> str:
    """Тип Postgres, которому должна соответствовать колонка реестра."""
    match column.type:
        case ColumnType.INT32:
            return "integer"
        case ColumnType.INT64:
            return "bigint"
        case ColumnType.DATE:
            return "date"
        case ColumnType.STRING:
            return "text"
        case ColumnType.DECIMAL:
            return f"numeric({column.precision},{column.scale})"


def _type_matches(column: ColumnSpec, pg_type: str) -> bool:
    if column.type is ColumnType.STRING:
        return pg_type.startswith(_STRING_PREFIXES)
    return pg_type == expected_pg_type(column)


def _nullability(nullable: bool) -> str:
    return "null" if nullable else "not null"


def compare(spec: TableSpec, source_columns: Sequence[SourceColumn]) -> None:
    """Чистая сверка без базы. Первое расхождение — SchemaMismatchError."""
    by_name = {c.name: c for c in source_columns}

    for column in spec.columns:
        src = by_name.get(column.name)
        if src is None:
            raise SchemaMismatchError(
                spec.table,
                column=column.name,
                expected=expected_pg_type(column),
                actual="колонки нет",
            )
        if not _type_matches(column, src.pg_type):
            raise SchemaMismatchError(
                spec.table,
                column=column.name,
                expected=expected_pg_type(column),
                actual=src.pg_type,
            )
        if column.nullable != src.nullable:
            raise SchemaMismatchError(
                spec.table,
                column=column.name,
                expected=_nullability(column.nullable),
                actual=_nullability(src.nullable),
            )

    registered = {c.name for c in spec.columns}
    for src in source_columns:
        if src.name not in registered:
            raise SchemaMismatchError(
                spec.table,
                column=src.name,
                expected="колонки нет",
                actual=src.pg_type,
            )


def check_source_schema(conn: psycopg.Connection, db_schema: str, spec: TableSpec) -> None:
    """Существование, права, затем колонки. До любой записи в озеро."""
    row = conn.execute(_TABLE_QUERY, (db_schema, spec.table)).fetchone()
    if row is None:
        raise SchemaMismatchError(
            spec.table,
            column="*",
            expected=f"таблица {db_schema}.{spec.table}",
            actual="таблицы нет",
        )
    if not row[0]:
        # Спецификация, раздел 13: так и должна заканчиваться попытка
        # загрузить client_pii — до извлечения, с понятной причиной.
        message = (
            f"у загрузчика нет прав на чтение {db_schema}.{spec.table}; "
            "персональные данные в озеро не загружаются (спецификация, раздел 13)"
        )
        raise ConfigError(message, table=spec.table)

    rows = conn.execute(_COLUMNS_QUERY, (db_schema, spec.table)).fetchall()
    compare(spec, [SourceColumn(name=r[0], pg_type=r[1], nullable=r[2]) for r in rows])
