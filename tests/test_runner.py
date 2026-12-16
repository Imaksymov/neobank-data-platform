"""Режим и окно загрузки таблицы. Без базы."""

from datetime import date

from ingestion.models import LoadMode
from ingestion.registry import load_registry
from ingestion.runner import mode_and_window

SPECS = {s.table: s for s in load_registry()}


def test_incremental_at_empty_state_is_backfill_up_to_yesterday() -> None:
    # Спецификация, разделы 6 и 8: первый запуск — вся история; сегодняшний
    # день не загружается, в живой системе он не завершён.
    assert mode_and_window(SPECS["trans"], date(2026, 12, 16)) == (
        LoadMode.BACKFILL,
        date(2026, 12, 15),
    )


def test_full_table_has_no_window() -> None:
    assert mode_and_window(SPECS["district"], date(2026, 12, 16)) == (LoadMode.FULL, None)


def test_window_crosses_year_boundary() -> None:
    assert mode_and_window(SPECS["trans"], date(2027, 1, 1))[1] == date(2026, 12, 31)
