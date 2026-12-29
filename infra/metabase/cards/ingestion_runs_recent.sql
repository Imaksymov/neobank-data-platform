-- Последние запуски: что, когда, каким кодом и с каким итогом.
select
    r.started_at as "Начат (UTC)",
    left(r.run_id::text, 8) as "Запуск",
    r.source_name as "Источник",
    r.triggered_by as "Инициатор",
    r.status as "Статус",
    round(extract(epoch from r.finished_at - r.started_at)::numeric, 1) as "Секунд",
    count(tl.table_name) as "Таблиц",
    coalesce(sum(tl.rows_written), 0) as "Строк записано",
    r.error_class as "Ошибка",
    left(r.code_version, 12) as "Код"
from meta.ingestion_run as r
left join meta.ingestion_table_load as tl on r.run_id = tl.run_id
group by r.run_id
order by r.started_at desc
limit 50
