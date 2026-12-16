"""Бенчмарк недели 4: CSV против Parquet (без сжатия, snappy, zstd) на trans.

    uv run python benchmarks/compression.py

Методика:
- данные — настоящий berka.trans, извлечённый тем же экстрактором, что
  и загрузчик (роль ingestion_loader, только чтение);
- файлы на локальном диске, а не в MinIO: сравниваются форматы, а не сеть;
- каждое измерение — медиана из REPEATS прогонов: первый прогон медленнее
  из-за прогрева кэшей, единичный замер искажает фоновый процесс;
- кроме скорости проверяется правильность: sum(amount) после чтения
  сравнивается с суммой, посчитанной Postgres.

Время чтения здесь — из кэша страниц ОС: файл только что записан и
лежит в памяти, диск не читается. Выигрыш колоночного чтения в таких
условиях почти не виден, поэтому он измеряется напрямую — байтами,
которые нужно прочитать ради одной колонки. При чтении из S3 по сети
решают именно они.
"""

import statistics
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Final, Literal

import psycopg
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ingestion.config import load_settings
from ingestion.extract import extract_batches, snapshot
from ingestion.registry import load_registry

REPEATS: Final = 5
Codec = Literal["none", "snappy", "zstd"]


@dataclass(frozen=True)
class Result:
    name: str
    size: int
    write_s: float
    read_all_s: float
    read_amount_s: float
    amount_bytes: int  # сколько байт нужно прочитать, чтобы получить amount
    amount_type: str
    amount_sum: Decimal | float
    exact: bool


def median_time(action: Callable[[], object]) -> float:
    timings = []
    for _ in range(REPEATS):
        start = time.perf_counter()
        action()
        timings.append(time.perf_counter() - start)
    return statistics.median(timings)


def load_trans() -> tuple[pa.Table, Decimal]:
    settings = load_settings()
    spec = next(s for s in load_registry() if s.table == "trans")
    with psycopg.connect(settings.source.conninfo(), autocommit=True) as conn, snapshot(conn):
        row = conn.execute("select sum(amount) from berka.trans").fetchone()
        assert row is not None
        batches = list(extract_batches(conn, "berka", spec, settings.loader.chunk_size))
    return pa.Table.from_batches(batches), row[0]


def bench_parquet(table: pa.Table, path: Path, codec: Codec, expected: Decimal) -> Result:
    write_s = median_time(lambda: pq.write_table(table, path, compression=codec))
    read_all_s = median_time(lambda: pq.read_table(path))
    read_amount_s = median_time(lambda: pq.read_table(path, columns=["amount"]))
    amount = pq.read_table(path, columns=["amount"]).column("amount")
    total = pc.sum(amount).as_py()
    # Из метаданных: column chunks колонки amount во всех row groups.
    meta = pq.ParquetFile(path).metadata
    index = meta.schema.names.index("amount")
    amount_bytes = sum(
        meta.row_group(i).column(index).total_compressed_size for i in range(meta.num_row_groups)
    )
    return Result(
        name=f"Parquet {codec}",
        size=path.stat().st_size,
        write_s=write_s,
        read_all_s=read_all_s,
        read_amount_s=read_amount_s,
        amount_bytes=amount_bytes,
        amount_type=str(amount.type),
        amount_sum=total,
        exact=total == expected,
    )


def bench_csv(table: pa.Table, path: Path, gzipped: bool, expected: Decimal) -> Result:
    def write() -> None:
        if gzipped:
            with pa.CompressedOutputStream(str(path), "gzip") as out:
                pacsv.write_csv(table, out)
        else:
            pacsv.write_csv(table, path)

    def read(columns: list[str] | None = None) -> pa.Table:
        # Как читал бы CSV любой потребитель: типы угадываются по тексту.
        options = pacsv.ConvertOptions(include_columns=columns or [])
        return pacsv.read_csv(path, convert_options=options)

    write_s = median_time(write)
    read_all_s = median_time(read)
    # CSV — строчный формат: чтобы достать одну колонку, разбирается весь
    # файл; include_columns лишь отбрасывает остальные после разбора.
    read_amount_s = median_time(lambda: read(["amount"]))
    amount = read(["amount"]).column("amount")
    total = pc.sum(amount).as_py()
    return Result(
        name="CSV gzip" if gzipped else "CSV",
        size=path.stat().st_size,
        write_s=write_s,
        read_all_s=read_all_s,
        read_amount_s=read_amount_s,
        amount_bytes=path.stat().st_size,  # строчный формат: только весь файл
        amount_type=str(amount.type),
        amount_sum=total,
        exact=Decimal(str(total)) == expected and isinstance(total, Decimal),
    )


def main() -> None:
    table, expected = load_trans()
    print(f"trans: {table.num_rows:,} строк, в памяти Arrow {table.nbytes / 2**20:.1f} МБ")
    print(f"sum(amount) в Postgres: {expected}\n")

    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        results = [
            bench_csv(table, d / "trans.csv", False, expected),
            bench_csv(table, d / "trans.csv.gz", True, expected),
            *(
                bench_parquet(table, d / f"trans.{c}.parquet", c, expected)
                for c in ("none", "snappy", "zstd")
            ),
        ]

    base = results[0].size
    print(
        "| Формат | Размер, МБ | от CSV | Запись, с | Чтение всего, с "
        "| Чтение amount, с | Байт ради amount, МБ | Тип amount | sum(amount) | Точно |"
    )
    print("|---|---:|---:|---:|---:|---:|---:|---|---:|---|")
    for r in results:
        print(
            f"| {r.name} | {r.size / 2**20:.1f} | {r.size / base:.0%} | {r.write_s:.2f} "
            f"| {r.read_all_s:.3f} | {r.read_amount_s:.3f} | {r.amount_bytes / 2**20:.1f} "
            f"| {r.amount_type} "
            f"| {r.amount_sum} | {'да' if r.exact else '**нет**'} |"
        )


if __name__ == "__main__":
    main()
