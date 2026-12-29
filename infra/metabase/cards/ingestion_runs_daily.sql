-- Запуски по дням и статусам: картина за месяц одним взглядом.
select
    r.started_at::date as "День",
    r.status as "Статус",
    count(*) as "Запусков"
from meta.ingestion_run as r
where r.started_at >= now() - interval '30 days'
group by r.started_at::date, r.status
order by r.started_at::date, r.status
