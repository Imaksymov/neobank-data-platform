-- Объём озера по манифесту: что видят читатели и что — нет.
-- Сироты — объекты неуспешных запусков: лежат в MinIO, но ни один
-- читатель их не видит; удаляются отдельной зачисткой (раздел 4).
select
    f.table_name as "Таблица",
    count(*) filter (where r.status = 'succeeded') as "Файлов зафиксировано",
    coalesce(sum(f.row_count) filter (where r.status = 'succeeded'), 0) as "Строк зафиксировано",
    round(coalesce(sum(f.bytes) filter (where r.status = 'succeeded'), 0) / 1024.0) as "КБ зафиксировано",
    count(*) filter (where r.status <> 'succeeded') as "Файлов-сирот",
    round(coalesce(sum(f.bytes) filter (where r.status <> 'succeeded'), 0) / 1024.0) as "КБ сирот"
from meta.ingestion_file as f
inner join meta.ingestion_run as r on f.run_id = r.run_id
group by f.table_name
order by f.table_name
