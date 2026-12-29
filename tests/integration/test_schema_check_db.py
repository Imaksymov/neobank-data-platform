"""check_source_schema против настоящего каталога Postgres.

compare проверена модульными тестами; здесь — то, чего без базы не
проверить: запросы к pg_catalog, права роли и соответствие реестра
настоящему DDL (infra/sql/002_berka_ddl.sql).
"""

from collections.abc import Callable

import psycopg
import pytest
from psycopg import sql

from ingestion.errors import ConfigError, SchemaMismatchError
from ingestion.models import ColumnSpec, ColumnType, LoadMode, TableSpec
from ingestion.registry import load_registry
from ingestion.schema_check import check_source_schema

pytestmark = pytest.mark.integration


@pytest.fixture
def trans() -> TableSpec:
    return next(s for s in load_registry() if s.table == "trans")


# Сверка схемы Postgres — только для таблиц Postgres-источника; API НБУ
# проверяется валидацией ответа (ingestion/nbu.py).
@pytest.mark.parametrize(
    "spec", [s for s in load_registry() if s.source == "berka"], ids=lambda s: s.table
)
def test_registry_matches_berka(loader_conn: psycopg.Connection, spec: TableSpec) -> None:
    # Только чтение каталога: в berka ничего не меняется.
    check_source_schema(loader_conn, "berka", spec)


def test_missing_table_is_reported(
    loader_conn: psycopg.Connection, disposable_schema: str, trans: TableSpec
) -> None:
    with pytest.raises(SchemaMismatchError, match="таблицы нет"):
        check_source_schema(loader_conn, disposable_schema, trans)


def test_pii_is_refused_before_extraction(loader_conn: psycopg.Connection) -> None:
    # Настоящая berka.client_pii: проверяются права, выданные 006 и 009.
    # Колонки не важны — отказ должен случиться раньше их сверки.
    pii = TableSpec(
        source="berka",
        table="client_pii",
        mode=LoadMode.FULL,
        columns=(ColumnSpec(name="client_id", type=ColumnType.INT32, nullable=False),),
        primary_key=("client_id",),
    )
    with pytest.raises(ConfigError, match=r"нет прав на чтение berka\.client_pii"):
        check_source_schema(loader_conn, "berka", pii)


def test_type_change_is_caught(
    admin_conn: psycopg.Connection,
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    copy_table: Callable[[str], None],
    trans: TableSpec,
) -> None:
    copy_table("trans")
    check_source_schema(loader_conn, disposable_schema, trans)  # копия совпадает

    admin_conn.execute(
        sql.SQL("alter table {} alter column amount type numeric(14, 2)").format(
            sql.Identifier(disposable_schema, "trans")
        )
    )
    with pytest.raises(SchemaMismatchError, match=r"amount: .* в источнике numeric\(14,2\)"):
        check_source_schema(loader_conn, disposable_schema, trans)


def test_new_column_is_caught(
    admin_conn: psycopg.Connection,
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    copy_table: Callable[[str], None],
    trans: TableSpec,
) -> None:
    copy_table("trans")
    admin_conn.execute(
        sql.SQL("alter table {} add column fee numeric(12, 2)").format(
            sql.Identifier(disposable_schema, "trans")
        )
    )
    with pytest.raises(SchemaMismatchError, match="fee: в реестре колонки нет"):
        check_source_schema(loader_conn, disposable_schema, trans)
