"""Извлечение из Postgres чанками в RecordBatch с явной схемой.

Спецификация, раздел 7:
- все таблицы запуска читаются в одном снимке repeatable read read only:
  disp не сошлётся на клиента, которого ещё нет в выгрузке client;
- курсор на стороне сервера, чанки по chunk_size строк: в памяти
  загрузчика никогда не больше одного чанка;
- схема Arrow берётся из реестра, никакого вывода типов.

Строки сортируются по первичному ключу: без order by Postgres вправе
отдавать их в любом порядке, и part-00003 при повторе содержала бы другие
строки. Номер части детерминирован, только если детерминировано её
содержимое (раздел 4).

Преобразование строк в RecordBatch — чистая функция rows_to_batch:
её проверяют модульные тесты без базы.
"""

from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from typing import Any

import psycopg
import pyarrow as pa
from psycopg import sql

from ingestion.errors import SchemaMismatchError
from ingestion.models import TableSpec, Window


def window_filter(spec: TableSpec, window: Window) -> sql.Composable:
    """Условие окна — одно и то же для извлечения и контрольных сумм.

    Обе границы включительно: нижняя перечитывается намеренно (lookback),
    перекрытие гасит дедупликация в staging (спецификация, раздел 8).
    """
    if window.start is None and window.end is None:
        return sql.SQL("true")
    if spec.watermark_column is None:
        message = f"{spec.table}: окно без watermark_column"
        raise ValueError(message)
    column = sql.Identifier(spec.watermark_column)
    bounds: list[sql.Composable] = []
    if window.start is not None:
        bounds.append(sql.SQL("{} >= {}").format(column, sql.Literal(window.start)))
    if window.end is not None:
        bounds.append(sql.SQL("{} <= {}").format(column, sql.Literal(window.end)))
    return sql.SQL(" and ").join(bounds)


@contextmanager
def snapshot(conn: psycopg.Connection) -> Iterator[psycopg.Connection]:
    """Транзакция repeatable read read only на всё извлечение запуска.

    Снимок фиксируется первым запросом и действует до конца блока. Для
    читающей транзакции этого достаточно; аномалия перекоса записи из
    демонстрации недели 3 касается только пишущих.

    Настройки подключения восстанавливаются: иначе следующая транзакция
    на нём — запись журнала meta при фиксации — тоже была бы read only.
    """
    previous = (conn.isolation_level, conn.read_only)
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    conn.read_only = True
    try:
        with conn.transaction():
            yield conn
    except psycopg.OperationalError as exc:
        # Соединение умерло, пока блок уже падал с другой ошибкой: ROLLBACK
        # при выходе даёт «connection is lost» и подменил бы исходную
        # ошибку — например, SourceUnavailableError, которую ядро протокола
        # уже записало в журнал. Наружу уходит исходная.
        original = exc.__context__
        if conn.broken and original is not None:
            original.__suppress_context__ = True
            raise original from original.__cause__
        raise
    finally:
        if not conn.broken:
            conn.isolation_level, conn.read_only = previous


def rows_to_batch(rows: Sequence[tuple[Any, ...]], schema: pa.Schema, table: str) -> pa.RecordBatch:
    """Строки курсора → RecordBatch строго по схеме.

    pa.array с явным типом падает, а не округляет: лишний знак после
    запятой для decimal128(12, 2), переполнение int32. А nullable=False
    pyarrow при сборке батча не проверяет — это делается здесь.
    """
    columns = list(zip(*rows, strict=True)) if rows else [() for _ in schema]
    arrays: list[pa.Array[Any]] = []
    for field, values in zip(schema, columns, strict=True):
        try:
            array = pa.array(values, type=field.type)
        except (pa.ArrowInvalid, pa.ArrowTypeError, OverflowError) as exc:
            raise SchemaMismatchError(
                table,
                column=field.name,
                expected=str(field.type),
                actual=f"значение не помещается: {exc}",
            ) from exc
        if not field.nullable and array.null_count:
            raise SchemaMismatchError(
                table, column=field.name, expected="not null", actual=f"{array.null_count} null"
            )
        arrays.append(array)
    return pa.RecordBatch.from_arrays(arrays, schema=schema)


def extract_batches(
    conn: psycopg.Connection,
    db_schema: str,
    spec: TableSpec,
    chunk_size: int,
    window: Window | None = None,
) -> Iterator[pa.RecordBatch]:
    """Вся таблица чанками. Вызывать внутри snapshot(conn).

    Пустая таблица не даёт ни одного батча: файлы не пишутся, и
    LoadResult допускает успех без файлов при нуле строк.
    """
    if conn.info.transaction_status is not psycopg.pq.TransactionStatus.INTRANS:
        # Именованный курсор вне транзакции Postgres не создаст, а главное —
        # без общего снимка таблицы запуска рассогласуются.
        message = "extract_batches вызывается только внутри snapshot()"
        raise RuntimeError(message)

    query = sql.SQL("select {columns} from {table} where {window} order by {key}").format(
        columns=sql.SQL(", ").join(sql.Identifier(c.name) for c in spec.columns),
        table=sql.Identifier(db_schema, spec.table),
        window=window_filter(spec, window or Window()),
        key=sql.SQL(", ").join(sql.Identifier(k) for k in spec.primary_key),
    )
    schema = spec.arrow_schema()
    # Имя курсора — DECLARE на сервере: строки остаются в Postgres, клиент
    # забирает их порциями fetchmany. Обычный курсор забрал бы всё сразу.
    with conn.cursor(name=f"extract_{spec.table}") as cursor:
        cursor.execute(query)
        while rows := cursor.fetchmany(chunk_size):
            yield rows_to_batch(rows, schema, spec.table)
