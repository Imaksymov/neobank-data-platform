"""Интеграционные тесты: настоящие Postgres и MinIO.

Два подключения с разными ролями — как в жизни:
- admin (суперпользователь, root MinIO) только готовит одноразовую
  схему-копию или префикс и удаляет их после теста;
- loader (ingestion_loader) — то, под чем работает загрузчик. Тестируемый
  код получает только его, поэтому тесты проверяют и права тоже.

В berka тесты ничего не пишут: её данные сверены контрольными суммами
(спецификация, раздел 15). Изменения — только в схеме test_src_<случайное>.
В озере — только под raw/_test_<случайное>/.

Нет базы или MinIO: в CI тест падает (там база обязана быть, и пропуск означал бы
зелёную галочку без проверки), локально — пропускается с причиной в выводе.
"""

import os
import uuid
from collections.abc import Callable, Iterator
from datetime import date
from decimal import Decimal
from typing import NoReturn

import psycopg
import pytest
from psycopg import sql
from pyarrow import fs
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings

from ingestion.config import ENV_FILE, LakeSettings, SourceDbSettings
from ingestion.lake import open_lake
from ingestion.models import TableSpec
from ingestion.registry import load_registry

pytestmark = pytest.mark.integration


class AdminDbSettings(BaseSettings):
    """Суперпользователь из compose. Только для подготовки тестов."""

    model_config = {"env_file": ENV_FILE, "extra": "ignore"}

    user: str = Field(default="postgres", validation_alias="POSTGRES_USER")
    password: SecretStr = Field(default=SecretStr("postgres"), validation_alias="POSTGRES_PASSWORD")


class AdminLakeSettings(BaseSettings):
    """root MinIO из compose. Только для уборки за тестами."""

    model_config = {"env_file": ENV_FILE, "extra": "ignore"}

    user: str = Field(default="minioadmin", validation_alias="MINIO_ROOT_USER")
    password: SecretStr = Field(
        default=SecretStr("minioadmin"), validation_alias="MINIO_ROOT_PASSWORD"
    )


def _unavailable(reason: str, hint: str) -> NoReturn:
    if os.environ.get("CI"):
        pytest.fail(reason)
    pytest.skip(f"{reason} — {hint}")


def _connect(user: str, password: str) -> psycopg.Connection:
    source = SourceDbSettings()
    try:
        return psycopg.connect(
            host=source.host,
            port=source.port,
            dbname=source.dbname,
            user=user,
            password=password,
            autocommit=True,
            connect_timeout=3,
        )
    except psycopg.OperationalError as exc:
        _unavailable(f"Postgres недоступен ({source.host}:{source.port}): {exc}", "запусти make up")


@pytest.fixture
def admin_conn() -> Iterator[psycopg.Connection]:
    admin = AdminDbSettings()
    with _connect(admin.user, admin.password.get_secret_value()) as conn:
        yield conn


@pytest.fixture
def loader_conn() -> Iterator[psycopg.Connection]:
    source = SourceDbSettings()
    with _connect(source.user, source.password.get_secret_value()) as conn:
        yield conn


@pytest.fixture
def disposable_schema(admin_conn: psycopg.Connection) -> Iterator[str]:
    """Пустая схема, доступная загрузчику. Удаляется даже после падения теста."""
    name = f"test_src_{uuid.uuid4().hex[:8]}"
    schema = sql.Identifier(name)
    admin_conn.execute(sql.SQL("create schema {}").format(schema))
    admin_conn.execute(sql.SQL("grant usage on schema {} to ingestion_loader").format(schema))
    try:
        yield name
    finally:
        admin_conn.execute(sql.SQL("drop schema {} cascade").format(schema))


@pytest.fixture
def copy_table(admin_conn: psycopg.Connection, disposable_schema: str) -> Callable[[str], None]:
    """Копирует структуру таблицы berka (без данных) и выдаёт загрузчику select."""

    def copy(table: str) -> None:
        target = sql.Identifier(disposable_schema, table)
        admin_conn.execute(
            sql.SQL("create table {} (like {} including all)").format(
                target, sql.Identifier("berka", table)
            )
        )
        admin_conn.execute(sql.SQL("grant select on {} to ingestion_loader").format(target))

    return copy


@pytest.fixture
def admin_lake() -> fs.S3FileSystem:
    admin = AdminLakeSettings()
    settings = LakeSettings().model_copy(
        update={"access_key": admin.user, "secret_key": admin.password}
    )
    lake = open_lake(settings)
    try:
        lake.get_file_info("raw")
    except OSError as exc:
        _unavailable(f"MinIO недоступен ({settings.endpoint}): {exc}", "запусти make up")
    return lake


@pytest.fixture
def loader_lake() -> fs.S3FileSystem:
    return open_lake(LakeSettings())


@pytest.fixture
def lake_prefix(admin_lake: fs.S3FileSystem) -> Iterator[str]:
    """raw/_test_<случайное>. Удаляет root: загрузчику удаление не выдано.

    Префикс — прямо в корне бакета. Каталогов в S3 нет, pyarrow их
    изображает: удалив вложенный raw/_tests/<id>/, он оставил бы пустой
    объект-маркер raw/_tests/, чтобы «родительский каталог» не исчез.
    Родитель корневого префикса — сам бакет, маркер не нужен.
    """
    prefix = f"raw/_test_{uuid.uuid4().hex[:8]}"
    try:
        yield prefix
    finally:
        if admin_lake.get_file_info(prefix).type != fs.FileType.NotFound:
            admin_lake.delete_dir(prefix)


@pytest.fixture
def test_source(admin_conn: psycopg.Connection) -> Iterator[str]:
    """Имя источника для журнала. После теста — удаление его строк."""
    name = f"test_{uuid.uuid4().hex[:8]}"
    try:
        yield name
    finally:
        runs = "select run_id from meta.ingestion_run where source_name = %s"
        with admin_conn.transaction():
            for table in ("ingestion_file", "ingestion_table_load"):
                admin_conn.execute(f"delete from meta.{table} where run_id in ({runs})", (name,))
            admin_conn.execute("delete from meta.ingestion_run where source_name = %s", (name,))


@pytest.fixture
def key_prefix(lake_prefix: str) -> str:
    return lake_prefix.split("/", 1)[1] + "/"


# --- одноразовая копия источника с известными строками ----------------------

TRANS_ROWS = [
    (1, date(2020, 1, 5), Decimal("0.01"), Decimal("-0.01")),
    (2, date(2021, 6, 30), Decimal("9999999999.99"), Decimal("12.60")),
    (3, date(2021, 12, 31), Decimal("-0.01"), Decimal("0.00")),
    (4, date(2022, 1, 1), Decimal("500.00"), Decimal("1.00")),  # сегодня: за окном
]


@pytest.fixture
def source_copy(
    admin_conn: psycopg.Connection,
    disposable_schema: str,
    copy_table: Callable[[str], None],
    monkeypatch: pytest.MonkeyPatch,
) -> str:
    """Копии district и trans с известными строками; загрузчик читает их."""
    copy_table("district")
    copy_table("trans")
    admin_conn.execute(
        sql.SQL(
            "insert into {} (a1, a2, a3, a4, a5, a6, a7, a8, a9, a10, "
            "a11, a12, a13, a14, a15, a16) "
            "values (1, 'Hl.m. Praha', 'Prague', 1204953, 0, 0, 0, 1, 1, 100.0, "
            "12541, 0.29, 0.43, 167, 85677, 99107)"
        ).format(sql.Identifier(disposable_schema, "district"))
    )
    with admin_conn.cursor() as cur:
        cur.executemany(
            sql.SQL(
                "insert into {} (trans_id, account_id, date, type, amount, balance) "
                "values (%s, 1, %s, 'PRIJEM', %s, %s)"
            ).format(sql.Identifier(disposable_schema, "trans")),
            TRANS_ROWS,
        )
    monkeypatch.setenv("INGESTION_SOURCE_SCHEMA", disposable_schema)
    monkeypatch.setenv("INGESTION_CHUNK_SIZE", "2")  # trans — две части
    return disposable_schema


@pytest.fixture
def specs(test_source: str) -> list[TableSpec]:
    by_table = {s.table: s for s in load_registry()}
    return [by_table[t].model_copy(update={"source": test_source}) for t in ("district", "trans")]


@pytest.fixture
def trans_only(specs: list[TableSpec]) -> list[TableSpec]:
    return [s for s in specs if s.table == "trans"]
