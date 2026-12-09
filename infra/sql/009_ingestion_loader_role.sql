-- Роль загрузчика. Контракт — docs/design/ingestion.md, раздел 13.
--
-- Отдельный принципал, как ai_readonly и bi_readonly: не postgres. Пароль
-- совпадает с умолчанием в ingestion/config.py — до появления этой роли
-- загрузчик с умолчаниями падал с отказом в подключении, и это было
-- задумано: безопасный отказ вместо молча работающего суперпользователя.

create role ingestion_loader with login password 'ingestion_loader_local_only';

grant connect on database neobank to ingestion_loader;

-- --------------------------------------------------------------------
-- Источник: только чтение, явным списком таблиц
-- --------------------------------------------------------------------
-- У ai_readonly и bi_readonly права выдаются на все таблицы схемы плюс
-- default privileges, а PII отзываются отдельно (006). Для загрузчика
-- сознательно иначе: он копирует данные в озеро, где контроль доступа
-- слабее, чем в Postgres. Новая таблица не должна становиться ему
-- доступна сама — регистрация её в реестре упадёт с permission denied,
-- и право придётся выдать осознанно. client_pii в списке нет вовсе.
grant usage on schema berka to ingestion_loader;
grant select on
berka.district,
berka.client,
berka.account,
berka.disp,
berka.card,
berka.loan,
berka."order",
berka.trans
to ingestion_loader;

-- --------------------------------------------------------------------
-- Журнал загрузок: только дополняется
-- --------------------------------------------------------------------
-- delete не выдан нигде: история загрузок неизменяема с точки зрения
-- загрузчика. update — только там, где меняется статус. Манифест
-- обновлять нельзя вовсе: строка о записанном объекте — факт.
grant usage on schema meta to ingestion_loader;
grant select, insert, update on meta.ingestion_run to ingestion_loader;
grant select, insert, update on meta.ingestion_table_load to ingestion_loader;
grant select, insert on meta.ingestion_file to ingestion_loader;
grant select on meta.ingestion_state to ingestion_loader;

-- --------------------------------------------------------------------
-- Таймауты
-- --------------------------------------------------------------------
-- statement_timeout ограничивает отдельный запрос: выборка чанка и
-- подсчёт контрольных сумм занимают секунды, пять минут — защита от
-- запроса, ушедшего в полный перебор.
--
-- idle_in_transaction_session_timeout здесь, в отличие от read-only
-- ролей, намеренно большой. Загрузчик держит снимок repeatable read всё
-- время извлечения, а между выборками чанков пишет файлы в MinIO — для
-- Postgres это простой внутри транзакции. Короткий таймаут оборвал бы
-- снимок посреди загрузки медленного объекта.
alter role ingestion_loader set statement_timeout = '5min';
alter role ingestion_loader set idle_in_transaction_session_timeout = '30min';
