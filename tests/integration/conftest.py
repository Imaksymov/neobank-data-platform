"""Интеграционные тесты: настоящий Postgres.

Два подключения с разными ролями — как в жизни:
- admin (суперпользователь) только готовит одноразовую схему-копию и
  удаляет её после теста;
- loader (ingestion_loader) — то, под чем работает загрузчик. Тестируемый
  код получает только его, поэтому тесты проверяют и права тоже.

В berka тесты ничего не пишут: её данные сверены контрольными суммами
(спецификация, раздел 15). Изменения — только в схеме test_src_<случайное>.

Нет базы: в CI тест падает (там база обязана быть, и пропуск означал бы
зелёную галочку без проверки), локально — пропускается с причиной в выводе.
"""

import os
import uuid
from collections.abc import Callable, Iterator

import psycopg
import pytest
from psycopg import sql
from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings

from ingestion.config import ENV_FILE, SourceDbSettings

pytestmark = pytest.mark.integration


class AdminDbSettings(BaseSettings):
    """Суперпользователь из compose. Только для подготовки тестов."""

    model_config = {"env_file": ENV_FILE, "extra": "ignore"}

    user: str = Field(default="postgres", validation_alias="POSTGRES_USER")
    password: SecretStr = Field(default=SecretStr("postgres"), validation_alias="POSTGRES_PASSWORD")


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
        reason = f"Postgres недоступен ({source.host}:{source.port}): {exc}"
        if os.environ.get("CI"):
            pytest.fail(reason)
        pytest.skip(f"{reason} — запусти make up")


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
