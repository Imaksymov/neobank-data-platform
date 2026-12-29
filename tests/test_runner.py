"""Планирование окна загрузки. Без базы."""

from datetime import date

import pytest
from pydantic import ValidationError

from ingestion.config import load_settings
from ingestion.errors import ConfigError, SourceUnavailableError
from ingestion.models import LoadMode, Window
from ingestion.registry import load_registry
from ingestion.runner import code_version, plan_window, run_load

SPECS = {s.table: s for s in load_registry()}


def test_incremental_at_empty_state_is_backfill_up_to_yesterday() -> None:
    # Спецификация, разделы 6 и 8: первый запуск — вся история; сегодняшний
    # день не загружается, в живой системе он не завершён.
    plan = plan_window(
        SPECS["trans"], load_date=date(2026, 12, 16), watermark=None, lookback_days=2
    )
    assert plan == (LoadMode.BACKFILL, Window(end=date(2026, 12, 15)))


def test_full_table_has_no_window() -> None:
    plan = plan_window(
        SPECS["district"], load_date=date(2026, 12, 16), watermark=None, lookback_days=2
    )
    assert plan == (LoadMode.FULL, Window())


def test_window_crosses_year_boundary() -> None:
    plan = plan_window(SPECS["trans"], load_date=date(2027, 1, 1), watermark=None, lookback_days=2)
    assert plan[1].end == date(2026, 12, 31)


def test_watermark_gives_incremental_window_with_lookback() -> None:
    plan = plan_window(
        SPECS["trans"], load_date=date(2026, 12, 16), watermark=date(2026, 12, 15), lookback_days=2
    )
    assert plan == (LoadMode.INCREMENTAL, Window(start=date(2026, 12, 13), end=date(2026, 12, 15)))


def test_skipped_days_are_not_lost() -> None:
    # Окно от зафиксированного водяного знака, а не «вчера минус lookback».
    plan = plan_window(
        SPECS["trans"], load_date=date(2027, 1, 5), watermark=date(2026, 12, 15), lookback_days=2
    )
    assert plan[1] == Window(start=date(2026, 12, 13), end=date(2027, 1, 4))


@pytest.mark.parametrize(
    "window",
    [
        Window(start=date(2020, 1, 1), end=date(2020, 12, 31)),
        Window(end=date(2020, 12, 31)),  # с начала истории
    ],
    ids=["bounded", "from-beginning"],
)
def test_explicit_backfill_for_incremental(window: Window) -> None:
    plan = plan_window(
        SPECS["trans"],
        load_date=date(2026, 12, 16),
        watermark=date(2026, 12, 15),
        lookback_days=2,
        backfill=window,
    )
    assert plan == (LoadMode.BACKFILL, window)


@pytest.mark.parametrize(
    ("table", "watermark", "backfill", "match"),
    [
        ("district", None, Window(end=date(2020, 1, 1)), "только для incremental"),
        ("trans", None, Window(start=date(2020, 1, 1)), "правая граница backfill"),
        ("trans", None, Window(end=date(2026, 12, 16)), "не позже 2026-12-15"),
        ("trans", date(2026, 12, 25), None, "не согласуется с load_date"),
    ],
    ids=[
        "backfill-full-table",
        "backfill-no-end",
        "backfill-includes-today",
        "watermark-in-future",
    ],
)
def test_bad_plans_are_config_errors(
    table: str, watermark: date | None, backfill: Window | None, match: str
) -> None:
    with pytest.raises(ConfigError, match=match):
        plan_window(
            SPECS[table],
            load_date=date(2026, 12, 16),
            watermark=watermark,
            lookback_days=2,
            backfill=backfill,
        )


def test_window_start_after_end_is_impossible() -> None:
    with pytest.raises(ValidationError, match="позже"):
        Window(start=date(2021, 1, 2), end=date(2021, 1, 1))


def test_unreachable_postgres_is_retriable(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("POSTGRES_PORT", "5999")
    with pytest.raises(SourceUnavailableError, match="Postgres недоступен"):
        run_load(load_settings(), [SPECS["trans"]])


def test_code_version_without_git_is_unknown(monkeypatch: pytest.MonkeyPatch) -> None:
    # Загрузчик в контейнере без git не должен падать из-за подписи версии.
    def no_git(*_args: object, **_kwargs: object) -> None:
        raise FileNotFoundError("git")

    monkeypatch.setattr("ingestion.runner.subprocess.run", no_git)
    assert code_version() == "unknown"
