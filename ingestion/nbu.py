"""Источник nbu: API НБУ — курсы валют и учётная ставка (неделя 6).

Тот же протокол фиксации, что и для Postgres (спецификация, раздел 16):
окно — диапазон дат, водяной знак — дата. Отличается только экстрактор.

Решения по фактическому поведению API (проверено 2026-12-29):
- один запрос — одна дата (`?date=yyyymmdd&json`); выходные API отдаёт
  сам, курсом пятницы, поэтому LVCF-заполнения в загрузке нет;
- будущая дата — пустой список, а не ошибка: «нет строк» — нормальный
  ответ;
- JSON разбирается с parse_float=Decimal: курс бывает 0.0000898, и через
  float он не был бы точным;
- каждая запись валидируется pydantic с extra="forbid": новое, пропавшее
  или переименованное поле — SchemaMismatchError, а не тихая подстройка;
- дата записи обязана совпадать с запрошенной: иначе ответ не про то
  окно, которое мы фиксируем.

У API нет снимка: два запроса одного окна могут вернуть разное. Поэтому
окно скачивается один раз, и контрольные суммы источника и батчи для
записи считаются по одним и тем же записям.

Повторы — только для временных отказов (сеть, таймаут, 429, 5xx), как
PUT/GET в writer: экспоненциальная задержка со случайной добавкой. После
NBU_ATTEMPTS попыток — SourceUnavailableError, код 75.
"""

import json
import time
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, Final
from uuid import UUID

import httpx
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from ingestion.checksum import records_checksum
from ingestion.config import NbuSettings, Settings
from ingestion.errors import ConfigError, SchemaMismatchError, SourceUnavailableError
from ingestion.extract import rows_to_batch
from ingestion.journal import Trigger
from ingestion.log import get_logger
from ingestion.models import Checksum, TableSpec, Window
from ingestion.runner import Extractor, execute_run

NBU_ATTEMPTS: Final = 4
_RETRIABLE_STATUS: Final = frozenset({429, 500, 502, 503, 504})
_WAIT = wait_exponential_jitter(initial=0.5, max=8, jitter=0.5)
_sleep = time.sleep  # подменяется в тестах, чтобы не ждать по-настоящему


def _no_float(value: object) -> object:
    # ValueError, не TypeError: pydantic превращает в ValidationError только
    # ValueError и AssertionError — TypeError пролетел бы сырым, мимо
    # SchemaMismatchError (поймано тестом).
    if isinstance(value, float):
        message = "число пришло float: точность уже потеряна, нужен parse_float=Decimal"
        raise ValueError(message)
    return value


class ExchangeRecord(BaseModel):
    """Запись statdirectory/exchange. Поля — как в API."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    r030: int
    txt: str
    rate: Decimal
    cc: str = Field(pattern=r"^[A-Z]{3}$")
    exchangedate: date
    special: str | None

    _rate = field_validator("rate", mode="before")(_no_float)

    @field_validator("exchangedate", mode="before")
    @classmethod
    def _date(cls, value: object) -> object:
        return datetime.strptime(value, "%d.%m.%Y").date() if isinstance(value, str) else value


class KeyRateRecord(BaseModel):
    """Запись statdirectory/key: учётная ставка и ставки овернайт."""

    model_config = ConfigDict(frozen=True, extra="forbid")

    dt: date
    txt: str
    txten: str
    id_api: str
    leveli: int
    parent: str
    freq: str
    tzep: str
    value: Decimal

    _value = field_validator("value", mode="before")(_no_float)

    @field_validator("dt", mode="before")
    @classmethod
    def _date(cls, value: object) -> object:
        return datetime.strptime(value, "%Y%m%d").date() if isinstance(value, str) else value


@dataclass(frozen=True)
class Endpoint:
    path: str
    model: type[BaseModel]
    date_field: str


ENDPOINTS: Final[dict[str, Endpoint]] = {
    "exchange_rates": Endpoint("exchange", ExchangeRecord, "exchangedate"),
    "key_rates": Endpoint("key", KeyRateRecord, "dt"),
}


def _get_json(client: httpx.Client, url: str, params: dict[str, str]) -> Any:
    try:
        response = client.get(url, params=params)
    except httpx.TransportError as exc:
        message = f"НБУ недоступен: {url} {params}: {exc!r}"
        raise SourceUnavailableError(message) from exc
    if response.status_code in _RETRIABLE_STATUS:
        message = f"НБУ: {url} {params}: HTTP {response.status_code}"
        raise SourceUnavailableError(message)
    if response.status_code != httpx.codes.OK:
        # 4xx кроме 429 — запрос неверен: повтор отказал бы так же.
        message = f"НБУ: {url} {params}: HTTP {response.status_code} {response.text[:200]}"
        raise ConfigError(message)
    return json.loads(response.text, parse_float=Decimal)


def _with_retries(url: str, params: dict[str, str], client: httpx.Client) -> Any:
    def log_retry(state: RetryCallState) -> None:
        get_logger().warning(
            "nbu_retry",
            url=url,
            params=params,
            attempt=state.attempt_number,
            error=str(state.outcome.exception()) if state.outcome else None,
        )

    retrying = Retrying(
        retry=retry_if_exception_type(SourceUnavailableError),
        stop=stop_after_attempt(NBU_ATTEMPTS),
        wait=_WAIT,
        sleep=_sleep,
        before_sleep=log_retry,
        reraise=True,
    )
    return retrying(lambda: _get_json(client, url, params))


def fetch_day(
    client: httpx.Client, base_url: str, spec: TableSpec, day: date
) -> list[dict[str, Any]]:
    """Записи одной даты: запрос с повторами, валидация, проверка даты."""
    endpoint = ENDPOINTS[spec.table]
    payload = _with_retries(
        f"{base_url}/{endpoint.path}", {"date": day.strftime("%Y%m%d"), "json": ""}, client
    )
    if not isinstance(payload, list):
        raise SchemaMismatchError(
            spec.table, column="*", expected="JSON-массив записей", actual=type(payload).__name__
        )
    records: list[dict[str, Any]] = []
    for item in payload:
        try:
            record = endpoint.model.model_validate(item).model_dump()
        except ValidationError as exc:
            error = exc.errors()[0]
            raise SchemaMismatchError(
                spec.table,
                column=".".join(str(p) for p in error["loc"]) or "*",
                expected="поле по контракту ответа",
                actual=f"{error['msg']} ({day})",
            ) from exc
        if record[endpoint.date_field] != day:
            raise SchemaMismatchError(
                spec.table,
                column=endpoint.date_field,
                expected=str(day),
                actual=str(record[endpoint.date_field]),
            )
        records.append(record)
    return records


def _days(window: Window) -> list[date]:
    if window.start is None or window.end is None:
        message = "окно API без границы — ядро протокола обязано задать earliest"
        raise ConfigError(message)
    return [window.start + timedelta(days=i) for i in range((window.end - window.start).days + 1)]


class NbuExtractor:
    """Окно скачивается один раз: у API нет снимка, и суммы и батчи
    обязаны считаться по одним и тем же записям."""

    def __init__(self, client: httpx.Client, settings: NbuSettings, chunk_size: int) -> None:
        self.client, self.settings, self.chunk_size = client, settings, chunk_size
        self._cache: dict[tuple[str, Window], list[dict[str, Any]]] = {}

    def _records(self, spec: TableSpec, window: Window) -> list[dict[str, Any]]:
        key = (spec.table, window)
        if key not in self._cache:
            days = _days(window)
            started = time.perf_counter()
            # Ограниченная параллельность: map сохраняет порядок дат, а
            # первая же ошибка дня поднимается наружу и роняет запуск.
            with ThreadPoolExecutor(max_workers=self.settings.concurrency) as pool:
                per_day = pool.map(
                    lambda d: fetch_day(self.client, self.settings.base_url, spec, d), days
                )
                records = [r for day_records in per_day for r in day_records]
            records.sort(key=lambda r: tuple(r[k] for k in spec.primary_key))
            get_logger().info(
                "nbu_fetched",
                table=spec.table,
                days=len(days),
                rows=len(records),
                seconds=round(time.perf_counter() - started, 1),
            )
            self._cache[key] = records
        return self._cache[key]

    def checksum(self, spec: TableSpec, window: Window) -> Checksum:
        return records_checksum(spec, self._records(spec, window))

    def batches(self, spec: TableSpec, window: Window) -> Iterator[pa.RecordBatch]:
        records = self._records(spec, window)
        schema = spec.arrow_schema()
        names = [c.name for c in spec.columns]
        for i in range(0, len(records), self.chunk_size):
            rows = [tuple(r[n] for n in names) for r in records[i : i + self.chunk_size]]
            yield rows_to_batch(rows, schema, spec.table)


@contextmanager
def open_nbu(
    settings: Settings, specs: Sequence[TableSpec], transport: httpx.BaseTransport | None = None
) -> Iterator[Extractor]:
    unknown = sorted(s.table for s in specs if s.table not in ENDPOINTS)
    if unknown:
        message = f"нет эндпоинта НБУ для таблиц: {unknown}"
        raise ConfigError(message)
    with httpx.Client(
        timeout=settings.nbu.timeout_seconds,
        transport=transport,
        # Заголовки HTTP — только ASCII, как и application_name в Postgres.
        headers={"User-Agent": "neobank-data-platform/0.1 (training project)"},
    ) as client:
        yield NbuExtractor(client, settings.nbu, settings.loader.chunk_size)


def years_before(day: date, years: int) -> date:
    try:
        return day.replace(year=day.year - years)
    except ValueError:  # 29 февраля в невисокосный год
        return day.replace(year=day.year - years, day=28)


def run_nbu_load(
    settings: Settings,
    specs: Sequence[TableSpec],
    *,
    triggered_by: Trigger = "manual",
    key_prefix: str = "",
    load_date: date | None = None,
    backfill: Window | None = None,
    transport: httpx.BaseTransport | None = None,
) -> UUID:
    """Загрузка таблиц НБУ одним запуском. Пустое состояние — история за
    NBU_HISTORY_YEARS лет (бэкфилл плана недели 6)."""
    load_date = load_date or datetime.now(UTC).date()

    def open_extractor(selected: Sequence[TableSpec]) -> AbstractContextManager[Extractor]:
        return open_nbu(settings, selected, transport)

    return execute_run(
        settings,
        specs,
        open_extractor,
        triggered_by=triggered_by,
        key_prefix=key_prefix,
        load_date=load_date,
        backfill=backfill,
        earliest=years_before(load_date, settings.nbu.history_years),
    )
