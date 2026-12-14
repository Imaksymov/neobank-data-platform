"""extract_batches и snapshot против настоящего Postgres.

Строки вставляются только в одноразовую копию trans (test_src_*),
в berka тесты не пишут.
"""

import random
from collections.abc import Callable

import psycopg
import pytest
from psycopg import sql

from ingestion.extract import extract_batches, snapshot
from ingestion.models import TableSpec
from ingestion.registry import load_registry

pytestmark = pytest.mark.integration


@pytest.fixture
def trans() -> TableSpec:
    return next(s for s in load_registry() if s.table == "trans")


@pytest.fixture
def trans_copy(
    admin_conn: psycopg.Connection, disposable_schema: str, copy_table: Callable[[str], None]
) -> Callable[[list[int]], None]:
    """Копия trans; возвращает функцию вставки строк с заданными trans_id."""
    copy_table("trans")
    insert = sql.SQL(
        "insert into {} (trans_id, account_id, date, type, amount, balance) "
        "values (%s, 1, date '2020-01-01', 'PRIJEM', 12.60, 100.00)"
    ).format(sql.Identifier(disposable_schema, "trans"))

    def add(ids: list[int]) -> None:
        with admin_conn.cursor() as cur:
            cur.executemany(insert, [(i,) for i in ids])

    return add


def test_chunks_are_sized_and_ordered_by_key(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_copy: Callable[[list[int]], None],
    trans: TableSpec,
) -> None:
    ids = list(range(1, 26))
    random.Random(4).shuffle(ids)  # вставка вперемешку, сид — для воспроизводимости
    trans_copy(ids)

    with snapshot(loader_conn):
        batches = list(extract_batches(loader_conn, disposable_schema, trans, chunk_size=10))

    assert [b.num_rows for b in batches] == [10, 10, 5]
    assert all(b.schema.equals(trans.arrow_schema()) for b in batches)
    got = [i for b in batches for i in b.column("trans_id").to_pylist()]
    assert got == list(range(1, 26))


def test_snapshot_spans_all_queries_of_the_run(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_copy: Callable[[list[int]], None],
    trans: TableSpec,
) -> None:
    # Один запрос (курсор) видит свой снимок при любой изоляции — строка,
    # вставленная между его чанками, невидима и при read committed.
    # Проверено мутацией: такой тест проходил с READ_COMMITTED. Снимок
    # repeatable read нужен для НЕСКОЛЬКИХ запросов запуска (client, disp,
    # trans) — поэтому здесь два извлечения и чужой commit между ними.
    trans_copy(list(range(1, 26)))

    def extracted_rows() -> int:
        batches = extract_batches(loader_conn, disposable_schema, trans, chunk_size=10)
        return sum(b.num_rows for b in batches)

    with snapshot(loader_conn):
        before = extracted_rows()
        trans_copy([100])  # другое подключение, autocommit: строка зафиксирована
        after = extracted_rows()

    assert (before, after) == (25, 25)
    # Контроль, что строка действительно есть — иначе тест пустой.
    count = loader_conn.execute(
        sql.SQL("select count(*) from {}").format(sql.Identifier(disposable_schema, "trans"))
    ).fetchone()
    assert count == (26,)


def test_snapshot_is_read_only(admin_conn: psycopg.Connection, disposable_schema: str) -> None:
    # Подключение admin, а не loader: у loader нет прав на запись, и тест
    # упал бы из-за прав, ничего не доказав про READ ONLY.
    admin_conn.execute(
        sql.SQL("create table {} (x int)").format(sql.Identifier(disposable_schema, "w"))
    )
    with (
        pytest.raises(psycopg.errors.ReadOnlySqlTransaction),
        snapshot(admin_conn),
    ):
        admin_conn.execute(
            sql.SQL("insert into {} values (1)").format(sql.Identifier(disposable_schema, "w"))
        )


def test_extract_outside_snapshot_is_refused(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_copy: Callable[[list[int]], None],
    trans: TableSpec,
) -> None:
    trans_copy([1])
    with pytest.raises(RuntimeError, match="только внутри snapshot"):
        next(extract_batches(loader_conn, disposable_schema, trans, chunk_size=10))


def test_empty_table_gives_no_batches(
    loader_conn: psycopg.Connection,
    disposable_schema: str,
    trans_copy: Callable[[list[int]], None],
    trans: TableSpec,
) -> None:
    with snapshot(loader_conn):
        assert list(extract_batches(loader_conn, disposable_schema, trans, chunk_size=10)) == []
