-- Упавшие запуски за 7 дней. Не ноль — есть что разбирать:
-- причина в карточке «Упавшие запуски».
select count(*) as "Упавших за 7 дней"
from meta.ingestion_run
where
    status = 'failed'
    and started_at >= now() - interval '7 days'
