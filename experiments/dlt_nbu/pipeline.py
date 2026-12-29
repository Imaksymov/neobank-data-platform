"""Эксперимент недели 8: коннектор НБУ на dlt — для сравнения в ADR 001.

    uv sync --extra dlt
    uv run python experiments/dlt_nbu/pipeline.py

Не путь данных проекта: озеро и raw в DuckDB грузятся своим загрузчиком
(ingestion/). Здесь — два варианта того же коннектора на dlt:

- naive   — как в туториале: response.json() и вывод типов dlt;
- careful — parse_float=Decimal, явные типы колонок, ключ, merge,
            замороженный контракт схемы.

Окно 29.12.2021–31.01.2022 — в нём иранский риал с 8 знаками после
запятой (AF-007): на нём видно, что делает вывод типов с курсом.
"""

import json
import shutil
import time
from collections.abc import Iterator
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import dlt
import duckdb
import httpx

ROOT = Path(__file__).resolve().parents[2]
WORK = ROOT / "warehouse" / "dlt"
URL = "https://bank.gov.ua/NBUStatService/v1/statdirectory/exchange"
START, END = date(2021, 12, 29), date(2022, 1, 31)


def _days() -> list[date]:
    return [START + timedelta(days=i) for i in range((END - START).days + 1)]


def _fetch(day: date, *, exact: bool) -> list[dict[str, Any]]:
    response = httpx.get(URL, params={"date": f"{day:%Y%m%d}", "json": ""}, timeout=30)
    response.raise_for_status()
    rows: list[dict[str, Any]] = (
        json.loads(response.text, parse_float=Decimal) if exact else response.json()
    )
    for row in rows:
        row["exchangedate"] = datetime.strptime(row["exchangedate"], "%d.%m.%Y").date()
    return rows


@dlt.resource(name="exchange_rates", write_disposition="append")
def naive() -> Iterator[list[dict[str, Any]]]:
    for day in _days():
        yield _fetch(day, exact=False)


@dlt.resource(
    name="exchange_rates",
    primary_key=("exchangedate", "cc"),
    write_disposition="merge",
    columns={
        "rate": {"data_type": "decimal", "precision": 18, "scale": 8, "nullable": False},
        "exchangedate": {"data_type": "date", "nullable": False},
        "r030": {"data_type": "bigint", "nullable": False},
    },
    schema_contract={"columns": "freeze", "data_type": "freeze"},
)
def careful(extra_field: bool = False) -> Iterator[list[dict[str, Any]]]:
    for day in _days():
        rows = _fetch(day, exact=True)
        if extra_field:  # имитация: API добавил поле
            for row in rows:
                row["new_field"] = 1
        yield rows


def run(name: str, resource: Any) -> float:
    pipeline = dlt.pipeline(
        pipeline_name=f"nbu_{name}",
        pipelines_dir=str(WORK / "pipelines"),
        destination=dlt.destinations.duckdb(str(WORK / "dlt_nbu.duckdb")),
        dataset_name=f"nbu_{name}",
    )
    started = time.perf_counter()
    pipeline.run(resource)
    return time.perf_counter() - started


def report(con: duckdb.DuckDBPyConnection, schema: str) -> dict[str, Any]:
    table = f"{schema}.exchange_rates"
    rows, keys, total = con.execute(
        f"select count(*), count(distinct (exchangedate, cc)), sum(rate) from {table}"
    ).fetchone() or (None, None, None)
    irr = con.execute(
        f"select rate from {table} where cc = 'IRR' order by exchangedate limit 1"
    ).fetchone()
    kind = con.execute(
        "select data_type from information_schema.columns "
        "where table_schema = ? and table_name = 'exchange_rates' and column_name = 'rate'",
        [schema],
    ).fetchone()
    columns = [
        r[0]
        for r in con.execute(
            "select column_name from information_schema.columns "
            "where table_schema = ? and table_name = 'exchange_rates' order by ordinal_position",
            [schema],
        ).fetchall()
    ]
    return {
        "rows": rows,
        "keys": keys,
        "sum_rate": total,
        "irr": irr[0] if irr else None,
        "type": kind[0] if kind else None,
        "columns": columns,
    }


def main() -> None:
    shutil.rmtree(WORK, ignore_errors=True)
    timings = {
        "naive": run("naive", naive()),
        "careful": run("careful", careful()),
    }
    timings["naive (повтор)"] = run("naive", naive())
    timings["careful (повтор)"] = run("careful", careful())

    contract = "новое поле принято молча"
    try:
        run("careful", careful(extra_field=True))
    except Exception as exc:  # dlt оборачивает нарушение контракта в PipelineStepFailed
        contract = f"остановлено: {type(exc).__name__}: {str(exc).splitlines()[0][:120]}"

    naive_evolved = "нет"
    pipeline = dlt.pipeline(
        pipeline_name="nbu_naive_evolve",
        pipelines_dir=str(WORK / "pipelines"),
        destination=dlt.destinations.duckdb(str(WORK / "dlt_nbu.duckdb")),
        dataset_name="nbu_naive",
    )
    pipeline.run(
        [{"exchangedate": END, "cc": "XXX", "rate": 1.0, "new_field": 1}],
        table_name="exchange_rates",
    )

    with duckdb.connect(str(WORK / "dlt_nbu.duckdb"), read_only=True) as con:
        for schema in ("nbu_naive", "nbu_careful"):
            print(schema, report(con, schema))
        naive_columns = report(con, "nbu_naive")["columns"]
        naive_evolved = "да, добавлена колонка new_field" if "new_field" in naive_columns else "нет"
    with duckdb.connect(str(ROOT / "warehouse" / "neobank.duckdb"), read_only=True) as con:
        ours = con.execute(
            'select count(*), sum(rate) from raw."nbu__exchange_rates" '
            "where exchangedate between ? and ?",
            [START, END],
        ).fetchone()
    print("наш raw за то же окно:", ours)
    print("время, с:", {k: round(v, 1) for k, v in timings.items()})
    print("careful, новое поле при freeze:", contract)
    print("naive, новое поле без контракта:", naive_evolved)


if __name__ == "__main__":
    main()
