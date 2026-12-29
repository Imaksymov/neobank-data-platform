"""Источник НБУ через тот же протокол фиксации: мок HTTP, настоящие
Postgres и MinIO. Источник в журнале — test_<случайное>, объекты — под
raw/_test_*: тестовые запуски не сдвигают настоящий водяной знак nbu.
"""

from datetime import date
from decimal import Decimal
from typing import Any

import httpx
import psycopg
import pyarrow.parquet as pq
import pytest
from pyarrow import fs

from ingestion.config import load_settings
from ingestion.errors import SchemaMismatchError
from ingestion.models import TableSpec, Window
from ingestion.nbu import run_nbu_load, years_before
from ingestion.registry import load_registry

pytestmark = pytest.mark.integration

LOAD_DATE = date(2025, 1, 10)


def _body(request: httpx.Request, broken_on: date | None = None) -> httpx.Response:
    raw = request.url.params["date"]
    day = date(int(raw[:4]), int(raw[4:6]), int(raw[6:]))
    if request.url.path.endswith("/key"):
        text = (
            f'[{{"dt":"{raw}","txt":"Облікова ставка","txten":"NBU key policy rate",'
            '"id_api":"KEY_PolicyRate","leveli":1,"parent":"Key_Rates_NBU","freq":"D",'
            '"tzep":"T90","value":13.5}]'
        )
    else:
        extra = ',"new_field":1' if broken_on == day else ""
        text = (
            f'[{{"r030":840,"txt":"Долар США","rate":41.9292,"cc":"USD",'
            f'"exchangedate":"{day:%d.%m.%Y}","special":null{extra}}}]'
        )
    return httpx.Response(200, text=text)


def transport(broken_on: date | None = None) -> httpx.MockTransport:
    return httpx.MockTransport(lambda request: _body(request, broken_on))


@pytest.fixture
def nbu_specs(test_source: str) -> list[TableSpec]:
    return [
        s.model_copy(update={"source": test_source}) for s in load_registry() if s.source == "nbu"
    ]


def loads(conn: psycopg.Connection, source: str) -> list[tuple[Any, ...]]:
    return conn.execute(
        "select r.status, r.error_class, tl.table_name, tl.load_mode, tl.window_start, "
        "tl.window_end, tl.rows_written, tl.source_checksum = tl.lake_checksum "
        "from meta.ingestion_run as r "
        "join meta.ingestion_table_load as tl using (run_id) "
        "where r.source_name = %s order by r.started_at, tl.table_name",
        (source,),
    ).fetchall()


def watermarks(conn: psycopg.Connection, source: str) -> dict[str, date]:
    rows = conn.execute(
        "select table_name, watermark from meta.ingestion_state where source_name = %s", (source,)
    ).fetchall()
    return {r[0]: r[1] for r in rows}


def test_backfill_then_incremental_through_the_same_protocol(
    admin_conn: psycopg.Connection,
    admin_lake: fs.S3FileSystem,
    nbu_specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    settings = load_settings()
    window = Window(start=date(2024, 12, 30), end=date(2025, 1, 5))
    run_nbu_load(
        settings,
        nbu_specs,
        key_prefix=key_prefix,
        load_date=LOAD_DATE,
        backfill=window,
        transport=transport(),
    )
    assert watermarks(admin_conn, test_source) == {
        "exchange_rates": date(2025, 1, 5),
        "key_rates": date(2025, 1, 5),
    }

    run_nbu_load(
        settings, nbu_specs, key_prefix=key_prefix, load_date=LOAD_DATE, transport=transport()
    )
    rows = loads(admin_conn, test_source)
    assert [r[:2] for r in rows] == [("succeeded", None)] * 4
    # Второй запуск — инкремент от водяного знака с lookback: 3.01 … вчера.
    assert rows[2][2:7] == ("exchange_rates", "incremental", date(2025, 1, 3), date(2025, 1, 9), 7)
    assert all(r[7] for r in rows)  # все сверки сошлись
    assert watermarks(admin_conn, test_source)["exchange_rates"] == date(2025, 1, 9)

    # Файлы в озере — точные decimal, а не float.
    key = admin_conn.execute(
        "select object_key from meta.ingestion_file f join meta.ingestion_run r using (run_id) "
        "where r.source_name = %s and f.table_name = 'exchange_rates' limit 1",
        (test_source,),
    ).fetchone()
    assert key is not None
    table = pq.read_table(f"raw/{key[0]}", filesystem=admin_lake)
    assert str(table.schema.field("rate").type) == "decimal128(18, 8)"
    assert table.column("rate").to_pylist()[0] == Decimal("41.92920000")


def test_empty_state_backfills_configured_history(
    admin_conn: psycopg.Connection,
    nbu_specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("NBU_HISTORY_YEARS", "1")
    run_nbu_load(
        load_settings(),
        nbu_specs,
        key_prefix=key_prefix,
        load_date=LOAD_DATE,
        transport=transport(),
    )
    first = loads(admin_conn, test_source)[0]
    assert first[3:6] == ("backfill", years_before(LOAD_DATE, 1), date(2025, 1, 9))
    assert first[6] == 366  # 10.01.2024 … 09.01.2025


def test_format_change_mid_window_fails_the_run_and_keeps_watermark(
    admin_conn: psycopg.Connection,
    nbu_specs: list[TableSpec],
    key_prefix: str,
    test_source: str,
) -> None:
    window = Window(start=date(2024, 12, 30), end=date(2025, 1, 5))
    with pytest.raises(SchemaMismatchError, match="new_field"):
        run_nbu_load(
            load_settings(),
            nbu_specs,
            key_prefix=key_prefix,
            load_date=LOAD_DATE,
            backfill=window,
            transport=transport(broken_on=date(2025, 1, 2)),
        )
    statuses = {(r[0], r[1]) for r in loads(admin_conn, test_source)}
    assert statuses == {("failed", "SchemaMismatchError")}
    assert watermarks(admin_conn, test_source) == {}
