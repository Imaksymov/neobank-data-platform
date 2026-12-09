-- Журнал загрузок. Контракт — docs/design/ingestion.md, раздел 5.
--
-- Три таблицы и представление вместо одной изменяемой таблицы
-- состояния: состояние выводится из журнала успешных запусков, поэтому
-- разойтись с историей не может. «Обновить состояние» сводится к
-- «зафиксировать запуск».
--
-- Отличие от спецификации: инварианты продублированы ограничениями
-- CHECK. Модель LoadResult в Python их уже обеспечивает, но вывод
-- AF-004 — защита не должна держаться на том, что код соблюдает
-- инвариант. Строка, записанная в обход Python, база всё равно отвергнет.

-- --------------------------------------------------------------------
-- запуск: один запуск — один источник
-- --------------------------------------------------------------------
create table meta.ingestion_run (
    run_id uuid primary key,
    source_name text not null,
    triggered_by text not null,
    code_version text not null,
    started_at timestamptz not null default now(),
    finished_at timestamptz,
    status text not null,
    error_class text,
    error_message text,
    constraint ingestion_run_status_check
    check (status in ('running', 'succeeded', 'failed')),
    constraint ingestion_run_trigger_check
    check (triggered_by in ('manual', 'scheduled', 'backfill')),
    -- завершённый запуск обязан знать, когда завершился, и наоборот
    constraint ingestion_run_finished_check
    check ((status = 'running') = (finished_at is null)),
    -- упавший запуск без причины невозможно разобрать
    constraint ingestion_run_error_check
    check (status <> 'failed' or error_class is not null)
);

comment on table meta.ingestion_run is 'Запуски загрузчика: один запуск — один источник';
comment on column meta.ingestion_run.code_version is 'git sha кода, которым получены данные';

-- --------------------------------------------------------------------
-- загрузка таблицы в запуске: окно, счётчики, доказательства сверки
-- --------------------------------------------------------------------
create table meta.ingestion_table_load (
    run_id uuid not null references meta.ingestion_run (run_id),
    table_name text not null,
    load_mode text not null,
    window_start date,
    window_end date,
    rows_extracted bigint,
    rows_written bigint,
    source_checksum jsonb,
    lake_checksum jsonb,
    status text not null,
    primary key (run_id, table_name),
    constraint ingestion_table_load_status_check
    check (status in ('running', 'succeeded', 'failed')),
    constraint ingestion_table_load_mode_check
    check (load_mode in ('full', 'incremental', 'backfill')),
    constraint ingestion_table_load_window_check
    check (window_start is null or window_end is null or window_start <= window_end),
    -- то же, что в LoadResult: окно согласовано с режимом
    constraint ingestion_table_load_mode_window_check
    check (
        (load_mode = 'full' and window_start is null and window_end is null)
        or (load_mode = 'incremental' and window_start is not null and window_end is not null)
        or (load_mode = 'backfill' and window_end is not null)
    ),
    -- успех без сошедшейся сверки — противоречие, а не вариант успеха
    constraint ingestion_table_load_success_check
    check (
        status <> 'succeeded'
        or (
            rows_extracted = rows_written
            and source_checksum is not null
            and source_checksum = lake_checksum
        )
    )
);

comment on column meta.ingestion_table_load.source_checksum is
'посчитано Postgres в снимке источника; суммы строками — в JSON нет десятичного типа';
comment on column meta.ingestion_table_load.lake_checksum is 'посчитано по записанным файлам Parquet';

-- --------------------------------------------------------------------
-- манифест: какие объекты принадлежат какому запуску
-- --------------------------------------------------------------------
create table meta.ingestion_file (
    object_key text primary key,
    run_id uuid not null references meta.ingestion_run (run_id),
    table_name text not null,
    load_date date not null,
    row_count bigint not null,
    bytes bigint not null,
    sha256 text not null,
    constraint ingestion_file_counts_check check (row_count >= 0 and bytes >= 0)
);

comment on table meta.ingestion_file is
'Манифест. Видимость данных в озере определяется им, а не листингом бакета';

create index on meta.ingestion_file (run_id);

-- --------------------------------------------------------------------
-- состояние выводится, а не хранится
-- --------------------------------------------------------------------
-- Оба условия в where нужны, хотя по протоколу второе избыточно: с одним
-- условием ошибка в коде, пометившая запуск успешным при упавшей таблице,
-- сдвинула бы водяной знак за пределы зафиксированных данных (AF-004).
-- max(window_end), а не окно последнего запуска: иначе бэкфилл старого
-- периода, выполненный позже, откатил бы водяной знак назад.
create view meta.ingestion_state as
select
    r.source_name,
    tl.table_name,
    max(tl.window_end) as watermark,
    max(r.finished_at) as last_committed_at,
    count(*) as committed_loads
from meta.ingestion_table_load as tl
inner join meta.ingestion_run as r on tl.run_id = r.run_id
where
    r.status = 'succeeded'
    and tl.status = 'succeeded'
group by r.source_name, tl.table_name;

comment on view meta.ingestion_state is 'Водяной знак по таблицам, выведенный из журнала успешных загрузок';
