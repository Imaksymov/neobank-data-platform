"""Коннектор НБУ на замоканном HTTP (httpx.MockTransport). Без сети и базы.

Мок отвечает тем же форматом, что настоящий API (проверено 2026-12-29),
и умеет то, чего настоящий сервер по заказу не сделает: 503, обрыв,
сломанный формат.
"""

import threading
import time
from collections.abc import Callable
from datetime import date
from decimal import Decimal
from typing import Any

import httpx
import pytest
from pydantic import ValidationError

from ingestion.checksum import records_checksum
from ingestion.config import NbuSettings
from ingestion.errors import ConfigError, SchemaMismatchError, SourceUnavailableError
from ingestion.models import TableSpec, Window
from ingestion.nbu import ExchangeRecord, NbuExtractor, fetch_day, years_before
from ingestion.registry import load_registry

BASE = "https://nbu.test/statdirectory"
SPECS = {s.table: s for s in load_registry() if s.source == "nbu"}
DAY = date(2024, 12, 21)


def exchange_json(day: date) -> str:
    # Числа — как в настоящем ответе: без кавычек, до 7 знаков.
    d = day.strftime("%d.%m.%Y")
    tail = f'"exchangedate":"{d}","special":null'
    return (
        f'[{{"r030":840,"txt":"Долар США","rate":41.9292,"cc":"USD",{tail}}},'
        f'{{"r030":360,"txt":"Рупія","rate":0.0000898,"cc":"IDR",{tail}}}]'
    )


Handler = Callable[[httpx.Request], httpx.Response]


def by_date(body: Callable[[date], str]) -> Handler:
    def handle(request: httpx.Request) -> httpx.Response:
        day = date.fromisoformat(
            request.url.params["date"][:4]
            + "-"
            + request.url.params["date"][4:6]
            + "-"
            + request.url.params["date"][6:]
        )
        return httpx.Response(200, text=body(day))

    return handle


def client(handler: Handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))


@pytest.fixture
def sleeps(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    recorded: list[float] = []
    monkeypatch.setattr("ingestion.nbu._sleep", recorded.append)
    return recorded


def test_rates_are_parsed_exactly() -> None:
    records = fetch_day(client(by_date(exchange_json)), BASE, SPECS["exchange_rates"], DAY)
    idr = next(r for r in records if r["cc"] == "IDR")
    # Через float 0.0000898 не был бы точным: JSON разбирается в Decimal.
    assert idr["rate"] == Decimal("0.0000898")
    assert str(idr["rate"]) == "0.0000898"
    assert idr["exchangedate"] == DAY


@pytest.mark.parametrize(
    ("body", "column"),
    [
        (lambda d: exchange_json(d).replace('"special":null', '"special":null,"new":1', 1), "new"),
        (lambda d: exchange_json(d).replace('"cc":"USD",', "", 1), "cc"),
        (lambda d: exchange_json(d).replace('"rate":41.9292', '"rate":"сорок"', 1), "rate"),
    ],
    ids=["new-field", "missing-field", "wrong-type"],
)
def test_format_change_fails_loudly(body: Callable[[date], str], column: str) -> None:
    with pytest.raises(
        SchemaMismatchError, match=rf"exchange_rates\.0\.{column}|exchange_rates\.{column}"
    ):
        fetch_day(client(by_date(body)), BASE, SPECS["exchange_rates"], DAY)


def test_record_for_another_date_is_rejected() -> None:
    wrong = lambda _d: exchange_json(date(2024, 12, 20))  # noqa: E731
    with pytest.raises(SchemaMismatchError, match="exchangedate: в реестре 2024-12-21"):
        fetch_day(client(by_date(wrong)), BASE, SPECS["exchange_rates"], DAY)


def test_future_date_is_empty_not_an_error() -> None:
    assert fetch_day(client(by_date(lambda _d: "[\n]")), BASE, SPECS["exchange_rates"], DAY) == []


def test_float_rate_is_rejected_by_the_model() -> None:
    record = {"r030": 840, "txt": "USD", "rate": 41.9292, "cc": "USD"}
    with pytest.raises(ValidationError, match="float"):
        ExchangeRecord.model_validate(record | {"exchangedate": "21.12.2024", "special": None})


def _flaky(failures: int, status: int) -> tuple[Handler, list[int]]:
    calls: list[int] = []

    def handle(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) <= failures:
            return httpx.Response(status, text="Slow down")
        return by_date(exchange_json)(request)

    return handle, calls


def test_transient_errors_are_retried(sleeps: list[float]) -> None:
    handler, calls = _flaky(failures=2, status=503)
    records = fetch_day(client(handler), BASE, SPECS["exchange_rates"], DAY)
    assert (len(records), len(calls), len(sleeps)) == (2, 3, 2)


def test_retries_are_bounded(sleeps: list[float]) -> None:
    handler, calls = _flaky(failures=100, status=429)
    with pytest.raises(SourceUnavailableError, match="HTTP 429"):
        fetch_day(client(handler), BASE, SPECS["exchange_rates"], DAY)
    assert (len(calls), len(sleeps)) == (4, 3)


def test_client_error_is_not_retried(sleeps: list[float]) -> None:
    handler, calls = _flaky(failures=100, status=404)
    with pytest.raises(ConfigError, match="HTTP 404"):
        fetch_day(client(handler), BASE, SPECS["exchange_rates"], DAY)
    assert (len(calls), sleeps) == (1, [])


def test_network_error_is_retriable(sleeps: list[float]) -> None:
    def broken(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection reset", request=request)

    with pytest.raises(SourceUnavailableError, match="НБУ недоступен"):
        fetch_day(client(broken), BASE, SPECS["exchange_rates"], DAY)
    assert len(sleeps) == 3


def _extractor(handler: Handler, concurrency: int = 4) -> NbuExtractor:
    settings = NbuSettings.model_construct(
        base_url=BASE, concurrency=concurrency, timeout_seconds=5.0, history_years=5
    )
    return NbuExtractor(client(handler), settings, chunk_size=3)


def test_window_is_fetched_once_for_checksum_and_batches() -> None:
    # У API нет снимка: суммы и записанные строки — из одного скачивания.
    requested: list[str] = []

    def handle(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.params["date"])
        return by_date(exchange_json)(request)

    extractor = _extractor(handle)
    spec, window = SPECS["exchange_rates"], Window(start=date(2024, 12, 16), end=date(2024, 12, 22))
    checksum = extractor.checksum(spec, window)
    batches = list(extractor.batches(spec, window))

    assert len(requested) == 7  # по разу на дату, а не дважды
    assert checksum.row_count == sum(b.num_rows for b in batches) == 14
    assert [b.num_rows for b in batches] == [3, 3, 3, 3, 2]  # chunk_size=3
    assert checksum.sums == {"rate": Decimal("293.5050286")}  # 7 × (41.9292 + 0.0000898)


def test_concurrency_is_bounded() -> None:
    lock, in_flight, peak = threading.Lock(), [0], [0]

    def slow(request: httpx.Request) -> httpx.Response:
        with lock:
            in_flight[0] += 1
            peak[0] = max(peak[0], in_flight[0])
        time.sleep(0.02)
        with lock:
            in_flight[0] -= 1
        return by_date(exchange_json)(request)

    extractor = _extractor(slow, concurrency=3)
    extractor.checksum(
        SPECS["exchange_rates"], Window(start=date(2024, 1, 1), end=date(2024, 1, 20))
    )
    assert 1 < peak[0] <= 3


def test_records_checksum_quantizes_like_the_lake() -> None:
    spec: TableSpec = SPECS["key_rates"]
    records: list[dict[str, Any]] = [
        {"dt": date(2024, 1, 1), "value": Decimal("13.5")},
        {"dt": date(2024, 1, 2), "value": Decimal("16")},
    ]
    checksum = records_checksum(spec, records)
    assert {k: str(v) for k, v in checksum.sums.items()} == {"value": "29.5000"}
    assert (checksum.min_date, checksum.max_date) == (date(2024, 1, 1), date(2024, 1, 2))


def test_years_before_handles_leap_day() -> None:
    assert years_before(date(2024, 2, 29), 5) == date(2019, 2, 28)
    assert years_before(date(2026, 12, 29), 5) == date(2021, 12, 29)
