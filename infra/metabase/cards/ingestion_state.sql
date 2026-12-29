-- Состояние по таблицам — то же представление, из которого загрузчик
-- берёт водяной знак. Отставание считается от вчера: сегодняшний день
-- не загружается (спецификация, раздел 8).
select
    source_name as "Источник",
    table_name as "Таблица",
    watermark as "Водяной знак",
    (current_date - 1) - watermark as "Отставание, дней",
    last_committed_at as "Последняя фиксация (UTC)",
    committed_loads as "Успешных загрузок"
from meta.ingestion_state
order by source_name, table_name
