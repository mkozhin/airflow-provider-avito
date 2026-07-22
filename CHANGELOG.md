# Changelog

All notable changes to this project will be documented in this file.

## [0.3.1] - 2026-07-22

### Fixed

- Колонка выгрузки `cabinet_id` переименована в `account_id`, и её значение возвращено к `id` кабинета из коннекшена: в multi-форме — селектор `account_id` выбранного аккаунта, в single-форме — `login` (или `null`, если `login` не задан). Ранее в 0.3.0 в этом поле публиковался технический OAuth2 `client_id` — теперь `client_id` в выгрузку **не попадает**. Поле остаётся **первым** в `CALL_FIELDS`, число полей записи — по-прежнему 18. Цель — привести все Airflow-провайдеры к единому виду: колонка происхождения записи называется одинаково (`account_id`) и содержит бизнес-идентификатор кабинета, а в multi-форме **совпадает** с именем папки файлов/GCS/S3 и суффиксом BQ-таблицы (`{BASE_DIR}/{account_id}/...`, `{BQ_TABLE}_{account_id}`).
- **Breaking change для принявших 0.3.0:** колонка `cabinet_id` исчезает, вместо неё появляется `account_id` с **другим значением** (`id` кабинета вместо `client_id`). Потребителям (BQ-таблицы, CSV-парсеры по порядку/имени колонок) нужно обновить схемы и маппинги: переименовать колонку и пересчитать её содержимое. Версия остаётся патчем (0.3.1) — осознанное решение владельца, так как 0.3.0 фактически не эксплуатировалась.

## [0.3.0] - 2026-07-21

### Added

- Новое поле `cabinet_id` в каждой записи звонка — это `client_id` кабинета (реальный OAuth2-идентификатор из connection `extra`), к которому относится запись. Поле добавлено **первым** в `CALL_FIELDS` (перед `id`), поэтому число полей выросло с 17 до 18, а порядок колонок сместился — потребителям схем (BQ-таблицы, CSV-парсеры по порядку колонок) нужно учесть изменение. Значение разрешается один раз на вызов `get_calls` через `_get_credentials` (single- и multi-форма); поле `login` не используется. `cabinet_id` **всегда заполнен**: при отсутствии учётных данных `_get_credentials` бросает исключение и прерывает выгрузку, а не пишет `null`. В multi-форме `cabinet_id` — это `client_id` аккаунта, и он **отличается** от `account_id`, которым именуются пути файлов/GCS/S3 и суффиксы BQ-таблиц (в примере DAG `{BASE_DIR}/{account_id}/...`, `{BQ_TABLE}_{account_id}`) — не ожидайте совпадения колонки `cabinet_id` с именем таблицы/папки.

## [0.2.1] - 2026-06-26

### Fixed

- `AvitoCallsOperator`: `snapshot_ts` теперь берётся из `dag_run.start_date` (реальное wall-clock UTC время старта прогона) вместо `logical_date` (начало data interval). Для `@daily`-DAG с `catchup=False` `logical_date` всегда равнялся полуночи предыдущих суток, что нарушало семантику поля и дедупликацию при backfill.
- `AvitoHook.parse_connection`: некорректный тип поля `accounts` (не список) больше не вызывает `TypeError` — значение логируется и игнорируется. Аналогично для записей с нестроковым `id`.
- `AvitoHook._request_calls_page`: `_token` сбрасывается в `None` перед повторным исключением при двойном 401, чтобы следующий вызов не использовал устаревший токен.
- Warning-сообщения в `parse_connection` больше не логируют `client_id` / `client_secret` в открытом виде.

### Added

- `CALL_FIELDS: tuple[str, ...]` — публичная константа в `airflow_provider_avito.hooks.avito` с каноническим упорядоченным списком 17 полей записи. `_CSV_FIELDS` оператора теперь выводится из неё, гарантируя совпадение порядка колонок.

### Changed

- Внутренний рефакторинг без изменения внешнего поведения: логика разбора `connection.extra` вынесена в `parse_connection`; auth-lifecycle (кэш учёток, обновление токена) сосредоточен в `AvitoHook._request_calls_page`, `get_calls` упрощён до чистого цикла пагинации.

## [0.2.0] - 2026-06-17

### Added

- `AvitoCallsOperator`: новый параметр `add_snapshot_ts: bool = False`. Когда включён, в каждую JSON-запись (только для `output_format="json"`) добавляется поле `snapshot_ts` — `logical_date` запуска DAG в формате `YYYY-MM-DDTHH:MM:SS` — и в каждый элемент результата оператора. Позволяет строить версионированные (не перезаписывающие) пути в S3 и выбирать последний снапшот / историю изменений в ClickHouse/Spark. По умолчанию выключен — поведение без изменений.

### Removed

- `AvitoHook._make_request` / `get_calls`: убран параметр и поле `dateTimeTo` из тела запроса к `POST /cpa/v2/callsByTime`. `dateTimeTo` был добавлен в 0.1.1 как предполагаемая причина пустых `calls`, но настоящей причиной был баг разбора ответа (обёртка `{"result": {"calls": [...]}}`), исправленный в 0.1.2. Фильтрация по `date_to` на стороне клиента не менялась и продолжает работать как раньше.

## [0.1.2] - 2026-06-11

### Fixed

- `AvitoHook.get_calls`: реальный ответ API имеет структуру `{"result": {"calls": [...]}}`, а не `{"calls": [...]}` — из-за этого оператор всегда возвращал пустой список. Код теперь поддерживает оба формата.

### Changed

- Добавлено итоговое INFO-сообщение в конце `get_calls`: `Collected N calls for DATE_FROM — DATE_TO`.

## [0.1.1] - 2026-06-11

### Fixed

- `AvitoHook._make_request`: добавлен параметр `dateTimeTo` в тело запроса к `POST /cpa/v2/callsByTime`. Без него API возвращал пустой `{"calls": []}`, что приводило к тому, что `AvitoCallsOperator` возвращал `[]` и downstream-таски пропускались несмотря на наличие данных.

## [0.1.0] - 2026-06-11

### Added

- `AvitoHook` — OAuth2 client_credentials auth, token caching, pagination, retry on 429/5xx, token refresh on 401
- `AvitoCallsOperator` — collects calls for a date range, groups by day, writes JSONL or CSV files
- `get_accounts()` helper for multi-account connections
- Example DAGs: single account (`bq_and_s3_dag.py`) and multi-account (`bq_and_s3_multi_account_dag.py`) with BigQuery + S3 upload
- GitHub Actions CI/CD workflow for automated PyPI publishing on tag push
