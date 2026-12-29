-- Часов с последней успешной фиксации: жив ли конвейер.
-- Загрузчик ежедневный: больше 24 часов — запуск пропущен или падает.
select
    round(
        (extract(epoch from now() - max(finished_at)) / 3600)::numeric, 1
    ) as "Часов с последней фиксации"
from meta.ingestion_run
where status = 'succeeded'
