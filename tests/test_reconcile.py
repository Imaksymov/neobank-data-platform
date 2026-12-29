"""compare_counts: сравнение «дата → число ключей». Без базы."""

from datetime import date

from ingestion.reconcile import DateMismatch, compare_counts

D1, D2, D3 = date(2021, 12, 24), date(2021, 12, 30), date(2021, 12, 31)


def test_equal_counts_give_no_mismatches() -> None:
    counts = {D1: 3, D2: 5}
    assert compare_counts(counts, dict(counts)) == []


def test_missing_date_counts_as_zero_and_result_is_sorted() -> None:
    source = {D3: 2, D1: 1, D2: 4}
    lake = {D2: 4, D3: 1}  # D1 в озере нет вовсе
    assert compare_counts(source, lake) == [
        DateMismatch(D1, source_keys=1, lake_keys=0),
        DateMismatch(D3, source_keys=2, lake_keys=1),
    ]


def test_date_only_in_lake_is_a_mismatch_too() -> None:
    # Ключ в озере, которого нет в источнике, — тоже расхождение: например,
    # строку в источнике удалили (раздел 9: инкремент удалений не видит).
    assert compare_counts({}, {D2: 1}) == [DateMismatch(D2, source_keys=0, lake_keys=1)]
