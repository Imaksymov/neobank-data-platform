"""neobank-ingest check против настоящего Postgres: все расхождения сразу."""

from collections.abc import Callable

import psycopg
import pytest
from psycopg import sql
from typer.testing import CliRunner

from ingestion.cli import app

pytestmark = pytest.mark.integration


def test_check_reports_every_table(
    admin_conn: psycopg.Connection,
    disposable_schema: str,
    copy_table: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Расхождения в первой и последней таблице реестра, между ними — целая.
    # Расхождение только в последней не поймало бы остановку на первом
    # ✗: после неё прерывать уже нечего (проверено мутацией).
    for table in ("district", "loan", "trans"):
        copy_table(table)
    for table, column in (("district", "a10"), ("trans", "amount")):
        admin_conn.execute(
            sql.SQL("alter table {} alter column {} type numeric(14, 2)").format(
                sql.Identifier(disposable_schema, table), sql.Identifier(column)
            )
        )
    monkeypatch.setenv("INGESTION_SOURCE_SCHEMA", disposable_schema)

    # Аргументы не в порядке реестра: проверка идёт в порядке реестра.
    result = CliRunner().invoke(app, ["check", "-t", "trans", "-t", "loan", "-t", "district"])

    assert result.exit_code == 1
    lines = result.stdout.splitlines()
    assert [line[:10] for line in lines] == ["✗ district", "✓ loan", "✗ trans: t"]
    assert "в источнике numeric(14,2)" in lines[2]
    assert "расхождений: 2" in result.stderr
