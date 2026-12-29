# NeoBank Data Platform

Учебная платформа данных розничного банка на синтетических данных.
Имитирует продакшн-контур: OLTP-источник → озеро (Parquet/MinIO) →
хранилище → витрины → BI. Ведётся по 52-недельному плану —
[docs/plan/roadmap.md](docs/plan/roadmap.md), прогресс — [docs/plan/PROGRESS.md](docs/plan/PROGRESS.md).

## Быстрый старт

```
git clone <repo>
cd neobank-data-platform
uv sync --all-extras --dev
uv run pre-commit install
make up
```

Поднимет Postgres (`:5432`), MinIO (`:9001` консоль), Metabase (`:3000`).

Дальше нужны данные. Датасет Berka (PKDD'99) в репозиторий не входит —
положите восемь `.csv` в `data/raw/` (источники в
[docs/plan/context.md](docs/plan/context.md)), затем:

```
make load      # схема berka + синтетические PII
make metabase  # настройка Metabase и дашборд
```

## Архитектура

```mermaid
flowchart LR
    subgraph sources["Источники"]
        PG[("Postgres<br/>berka — OLTP")]
        API["API НБУ<br/>курсы, ставки"]
    end

    subgraph loader["Загрузчик · ingestion/"]
        LOCK["advisory-блокировка<br/>+ зачистка зависших"]
        EXT["снимок REPEATABLE READ<br/>или одно скачивание окна"]
        CHK["суммы источника"]
        PUT["Parquet zstd + sha256<br/>→ манифест"]
        VER["обратное чтение<br/>сверка до копейки"]
        COMMIT["commit_run —<br/>одна транзакция"]
        LOCK --> EXT --> CHK --> PUT --> VER --> COMMIT
    end

    subgraph lake["Озеро · MinIO"]
        RAW[["raw/&lt;источник&gt;/&lt;таблица&gt;/<br/>load_date=…/run_id=…/part-*.parquet"]]
    end

    META[("meta.ingestion_*<br/>журнал, манифест,<br/>водяные знаки")]

    subgraph dwh["Хранилище · DuckDB"]
        DRAW["raw.&lt;источник&gt;__&lt;таблица&gt;<br/>+ _loaded_at, _source_file, _run_id"]
        DBT["staging → marts<br/>dbt, недели 14+"]
        DRAW -.-> DBT
    end

    PG --> EXT
    API --> EXT
    PUT -- "объекты" --> RAW
    PUT -- "строки манифеста" --> META
    COMMIT -- "succeeded" --> META
    META -- "только успешные запуски" --> WH["warehouse"]
    RAW --> WH --> DRAW
    META --> MB["Metabase<br/>мониторинг загрузчика"]
    DBT -.-> BI["Metabase<br/>витрины"]
```

**Главная идея:** файлы пишутся под путём с `run_id` туда, куда никто не
смотрит, а видимыми их делает одна транзакция в `meta`. Читатель — и
хранилище, и любой другой — берёт список файлов из **манифеста успешных
запусков**, а не листингом бакета, поэтому недописанные файлы и файлы
убитых процессов для него не существуют. Контракт и все решения —
[docs/design/ingestion.md](docs/design/ingestion.md); выбор своего
загрузчика против dlt — [ADR-001](docs/adr/001-ingestion-framework.md).

## Команды

- `make up` / `make down` — окружение
- `make load` — загрузка источника из `data/raw/`
- `make metabase` — провижининг Metabase и дашбордов
- `make lint` / `make fmt` — ruff + mypy
- `make test` — pytest
- `make psql` — консоль базы

Загрузчик:

```
uv run neobank-ingest tables                 # реестр таблиц
uv run neobank-ingest check                  # схема Postgres против реестра, без записи
uv run neobank-ingest load                   # berka: инкремент от водяного знака
uv run neobank-ingest load --source nbu      # API НБУ
uv run neobank-ingest load -t trans --backfill-from 2026-01-01 --backfill-to 2026-01-31
uv run neobank-ingest reconcile              # сверка по датам: опоздания сильнее lookback
uv run neobank-ingest warehouse              # озеро → DuckDB raw
```

Коды выхода — для оркестратора: `0` зафиксировано, `75` временный отказ
(повторить), `1` нужен человек, `2` неверные аргументы.

## Данные

Схема источника и все его особенности —
[docs/models/source_berka.md](docs/models/source_berka.md).

Даты сдвинуты на современные (`meta.date_shift`), персональные данные
синтетические (Faker, фиксированный seed).

Роли доступа: `ai_readonly` для ассистента и `bi_readonly` для Metabase —
обе только на чтение и обе **без доступа к `berka.client_pii`**.

## Статус

Блок 1 «Данные и загрузка», недели 1–8 (см.
[docs/plan/PROGRESS.md](docs/plan/PROGRESS.md)): окружение и ИИ-контур,
источник, загрузчик Postgres → Parquet с протоколом фиксации, инкремент и
восстановление после сбоев, API НБУ с бэкфиллом 5 лет, хранилище DuckDB.
Неделя 7 (упражнение на верификацию) — [руководство](docs/plan/weeks/week-07-guide.md),
выполняет автор проекта.
