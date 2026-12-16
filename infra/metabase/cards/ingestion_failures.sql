-- Упавшие запуски и причины. Класс ошибки отвечает на главный вопрос:
-- RetriableError — можно повторить, FatalError — нужен человек.
select
    r.started_at as "Начат (UTC)",
    left(r.run_id::text, 8) as "Запуск",
    r.source_name as "Источник",
    r.error_class as "Класс ошибки",
    left(r.error_message, 300) as "Сообщение",
    string_agg(tl.table_name, ', ' order by tl.table_name) filter (where tl.status = 'failed') as "Таблицы failed"
from meta.ingestion_run as r
left join meta.ingestion_table_load as tl on r.run_id = tl.run_id
where r.status = 'failed'
group by r.run_id
order by r.started_at desc
limit 50
