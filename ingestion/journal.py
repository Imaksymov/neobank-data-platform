"""Журнал загрузок в meta: запуск, таблицы, манифест, фиксация.

Все функции принимают meta-подключение в режиме autocommit — отдельное от
подключения к источнику. Тому нужна одна долгая транзакция repeatable
read read only, а журналу — короткие, зафиксированные сразу: строка
running и строки манифеста должны пережить падение процесса (таблица
отказов, спецификация, раздел 10). Внутри транзакции снимка они
откатились бы вместе с ней и не оставили следа.

Единственная многострочная транзакция — commit_run: таблицы и запуск
становятся succeeded одним COMMIT. Это и есть момент истины
(спецификация, раздел 3, шаг 6).
"""

from collections.abc import Sequence
from datetime import date
from typing import Literal
from uuid import UUID

import psycopg
from psycopg.types.json import Jsonb

from ingestion.models import Checksum, LoadMode, LoadResult, Status, Window
from ingestion.writer import WrittenFile

Trigger = Literal["manual", "scheduled", "backfill"]

# Текст ошибки в журнале ограничен: трассировка на мегабайт в строке
# журнала мешает его читать, а полная остаётся в логе.
_MAX_ERROR_MESSAGE = 2000


def _checksum_json(checksum: Checksum) -> Jsonb:
    # mode="json": Decimal — строкой с сохранением масштаба ("12.60"),
    # date — ISO. JSON-число превратило бы сумму во float.
    return Jsonb(checksum.model_dump(mode="json"))


def try_lock_source(conn: psycopg.Connection, source: str) -> bool:
    """Сессионная advisory-блокировка источника (спецификация, раздел 11).

    Держится на meta-подключении, а не на отдельном: журнал пишет та же
    сессия, что держит блокировку (fencing). Оборвалась сессия — снята
    блокировка, но вместе с ней пропала и возможность что-либо
    зафиксировать: второй запуск не может работать одновременно с первым,
    который «не заметил» потерю блокировки.

    Снимается сама при закрытии соединения — в том числе при смерти
    процесса. Отсюда точная зачистка зависших запусков без таймаутов.
    """
    row = conn.execute(
        "select pg_try_advisory_lock(hashtextextended(%s, 0))", (_lock_key(source),)
    ).fetchone()
    return bool(row and row[0])


def unlock_source(conn: psycopg.Connection, source: str) -> None:
    """Явное снятие блокировки в конце запуска.

    Закрытие соединения тоже снимает её, но асинхронно: клиент уходит
    сразу, а серверный процесс отпускает блокировку чуть позже. Следующий
    запуск, начатый сразу после этого, мог получить ложный «источник
    занят» — поймано CI, где этот зазор заметен. Закрытие соединения
    остаётся страховкой на случай смерти процесса.
    """
    conn.execute("select pg_advisory_unlock(hashtextextended(%s, 0))", (_lock_key(source),))


def _lock_key(source: str) -> str:
    return f"neobank.ingestion:{source}"


def abandon_stale_runs(conn: psycopg.Connection, source: str) -> list[UUID]:
    """Все running этого источника → failed. Вызывать только под блокировкой.

    Раз блокировка у нас, любой running по источнику принадлежит мёртвому
    процессу: живой держал бы блокировку. Одной транзакцией — таблицы и
    запуски вместе.
    """
    with conn.transaction():
        rows = conn.execute(
            "update meta.ingestion_run set status = %s, finished_at = now(), "
            "error_class = 'AbandonedRun', "
            "error_message = 'процесс завершился, не зафиксировав запуск; "
            "помечен при старте следующего запуска' "
            "where source_name = %s and status = %s returning run_id",
            (Status.FAILED, source, Status.RUNNING),
        ).fetchall()
        stale = [r[0] for r in rows]
        if stale:
            conn.execute(
                "update meta.ingestion_table_load set status = %s "
                "where run_id = any(%s) and status = %s",
                (Status.FAILED, stale, Status.RUNNING),
            )
    return stale


def register_run(
    conn: psycopg.Connection, run_id: UUID, source: str, triggered_by: Trigger, code_version: str
) -> None:
    conn.execute(
        "insert into meta.ingestion_run (run_id, source_name, triggered_by, code_version, status) "
        "values (%s, %s, %s, %s, %s)",
        (run_id, source, triggered_by, code_version, Status.RUNNING),
    )


def read_watermark(conn: psycopg.Connection, source: str, table: str) -> date | None:
    """Водяной знак — выводится из журнала, а не хранится (раздел 5).

    max(window_end) успешных загрузок: поздний бэкфилл старого окна его не
    откатит. None — таблицу ещё ни разу не фиксировали.
    """
    row = conn.execute(
        "select watermark from meta.ingestion_state where source_name = %s and table_name = %s",
        (source, table),
    ).fetchone()
    return None if row is None else row[0]


def start_table(
    conn: psycopg.Connection,
    run_id: UUID,
    table: str,
    mode: LoadMode,
    window: Window,
) -> None:
    conn.execute(
        "insert into meta.ingestion_table_load "
        "(run_id, table_name, load_mode, window_start, window_end, status) "
        "values (%s, %s, %s, %s, %s, %s)",
        (run_id, table, mode, window.start, window.end, Status.RUNNING),
    )


def add_file(
    conn: psycopg.Connection, run_id: UUID, table: str, load_date: date, written: WrittenFile
) -> None:
    """Строка манифеста — сразу после подтверждения объекта хранилищем."""
    conn.execute(
        "insert into meta.ingestion_file "
        "(object_key, run_id, table_name, load_date, row_count, bytes, sha256) "
        "values (%s, %s, %s, %s, %s, %s, %s)",
        (
            written.object_key,
            run_id,
            table,
            load_date,
            written.row_count,
            written.bytes,
            written.sha256,
        ),
    )


def record_table(conn: psycopg.Connection, result: LoadResult) -> None:
    """Счётчики и обе стороны сверки. Статус running — до фиксации — или failed.

    succeeded здесь не ставится никогда: только commit_run, вместе с запуском.
    """
    if result.status is Status.SUCCEEDED:
        message = "record_table не ставит succeeded — это делает commit_run"
        raise ValueError(message)
    conn.execute(
        "update meta.ingestion_table_load set rows_extracted = %s, rows_written = %s, "
        "source_checksum = %s, lake_checksum = %s, status = %s "
        "where run_id = %s and table_name = %s",
        (
            result.rows_extracted,
            result.rows_written,
            _checksum_json(result.source_checksum),
            _checksum_json(result.lake_checksum),
            result.status,
            result.run_id,
            result.table,
        ),
    )


def commit_run(conn: psycopg.Connection, run_id: UUID, tables: Sequence[str]) -> None:
    """Фиксация: все таблицы и запуск — succeeded одним COMMIT.

    CHECK ingestion_table_load_success_check проверяет сверку ещё раз —
    уже базой: успех с несошедшимися суммами она не пропустит, даже если
    код ошибётся (AF-004).
    """
    with conn.transaction():
        cur = conn.execute(
            "update meta.ingestion_table_load set status = %s "
            "where run_id = %s and status = %s and table_name = any(%s)",
            (Status.SUCCEEDED, run_id, Status.RUNNING, list(tables)),
        )
        if cur.rowcount != len(tables):
            # Транзакция откатится: частичного успеха нет (раздел 2).
            message = f"фиксация: ожидалось {len(tables)} таблиц в running, найдено {cur.rowcount}"
            raise RuntimeError(message)
        conn.execute(
            "update meta.ingestion_run set status = %s, finished_at = now() "
            "where run_id = %s and status = %s",
            (Status.SUCCEEDED, run_id, Status.RUNNING),
        )


def fail_run(conn: psycopg.Connection, run_id: UUID, error: BaseException) -> None:
    """Запуск и его незавершённые таблицы — failed, с классом и текстом ошибки."""
    with conn.transaction():
        conn.execute(
            "update meta.ingestion_table_load set status = %s where run_id = %s and status = %s",
            (Status.FAILED, run_id, Status.RUNNING),
        )
        conn.execute(
            "update meta.ingestion_run set status = %s, finished_at = now(), "
            "error_class = %s, error_message = %s where run_id = %s",
            (Status.FAILED, type(error).__name__, str(error)[:_MAX_ERROR_MESSAGE], run_id),
        )
