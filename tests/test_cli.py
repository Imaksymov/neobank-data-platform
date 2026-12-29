"""CLI: коды выхода и потоки вывода. Без базы — run_load подменяется.

Коды выхода — договор с оркестратором, поэтому сравниваются с числами,
а не с константами из ingestion.cli: тест, импортирующий 75,
прошёл бы и после её замены с 75 на 1 — проверено мутацией.
"""

import uuid
from collections.abc import Callable
from datetime import date

import pytest
from typer.testing import CliRunner

from ingestion.cli import app
from ingestion.errors import (
    LockNotAcquiredError,
    SchemaMismatchError,
    SourceUnavailableError,
    VerificationError,
)
from ingestion.models import Window

runner = CliRunner()


@pytest.fixture
def no_postgres(monkeypatch: pytest.MonkeyPatch) -> None:
    # Порт, на котором заведомо никто не слушает.
    monkeypatch.setenv("POSTGRES_PORT", "5999")


def test_tables_lists_registry_in_order() -> None:
    result = runner.invoke(app, ["tables"])
    assert result.exit_code == 0
    lines = result.stdout.splitlines()
    assert [tuple(line.split()[:2]) for line in lines] == [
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
    trans = next(line for line in lines if line.split()[1] == "trans")
    assert trans.split()[2] == "incremental"
    assert "суммы: amount, balance" in trans


@pytest.mark.usefixtures("no_postgres")
def test_unknown_table_is_usage_error_before_connecting() -> None:
    # С недоступным Postgres код всё равно 2, а не 75: аргументы
    # проверяются до подключения.
    result = runner.invoke(app, ["check", "-t", "trans", "-t", "client_pii"])
    assert result.exit_code == 2
    assert "нет в реестре: client_pii" in result.stderr
    assert "trans" in result.stderr  # перечислены существующие


def _raising(exc: Exception) -> Callable[..., uuid.UUID]:
    def run_load(*_args: object, **_kwargs: object) -> uuid.UUID:
        raise exc

    return run_load


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (SourceUnavailableError("обрыв соединения"), 75),
        (LockNotAcquiredError("источник berka уже грузит другой запуск"), 75),
        (VerificationError("trans", source={"a": 1}, lake={"a": 2}), 1),
        (
            SchemaMismatchError(
                "trans", column="amount", expected="numeric(12,2)", actual="double"
            ),
            1,
        ),
    ],
    ids=["retriable", "lock-busy", "verification", "schema"],
)
def test_load_maps_errors_to_exit_codes(
    monkeypatch: pytest.MonkeyPatch, error: Exception, code: int
) -> None:
    monkeypatch.setattr("ingestion.cli.run_load", _raising(error))
    result = runner.invoke(app, ["load", "-t", "trans"])
    assert result.exit_code == code
    assert type(error).__name__ in result.stderr
    assert result.stdout == ""


def test_load_prints_only_run_id_to_stdout(monkeypatch: pytest.MonkeyPatch) -> None:
    run_id = uuid.uuid4()
    monkeypatch.setattr("ingestion.cli.run_load", lambda *_a, **_k: run_id)
    result = runner.invoke(app, ["load"])
    assert result.exit_code == 0
    # RUN=$(neobank-ingest load) должен получить чистый идентификатор.
    assert result.stdout == f"{run_id}\n"


def test_bad_config_is_fatal(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("INGESTION_CHUNK_SIZE", "0")
    result = runner.invoke(app, ["check"])
    assert result.exit_code == 1
    assert "конфигурация" in result.stderr


@pytest.mark.usefixtures("no_postgres")
def test_check_without_postgres_is_retriable() -> None:
    result = runner.invoke(app, ["check", "-t", "district"])
    assert result.exit_code == 75
    assert "Postgres недоступен" in result.stderr


@pytest.mark.parametrize(
    ("args", "match"),
    [
        (["--backfill-from", "2020-01-01"], "правая граница окна обязательна"),
        (["--backfill-from", "2020-02-01", "--backfill-to", "2020-01-01"], "позже"),
    ],
    ids=["from-without-to", "reversed"],
)
def test_bad_backfill_window_is_usage_error(args: list[str], match: str) -> None:
    result = runner.invoke(app, ["load", "-t", "trans", *args])
    assert result.exit_code == 2
    assert match in result.stderr


def test_backfill_window_reaches_run_load(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def run_load(*_args: object, **kwargs: object) -> uuid.UUID:
        seen.update(kwargs)
        return uuid.uuid4()

    monkeypatch.setattr("ingestion.cli.run_load", run_load)
    args = ["load", "-t", "trans", "--backfill-from", "2020-01-01", "--backfill-to", "2020-12-31"]
    result = runner.invoke(app, args)
    assert result.exit_code == 0
    assert seen["backfill"] == Window(start=date(2020, 1, 1), end=date(2020, 12, 31))
    assert seen["triggered_by"] == "backfill"
