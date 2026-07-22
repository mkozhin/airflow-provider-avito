# Переименовать колонку `cabinet_id` → `account_id`, значение = `id` кабинета

## Overview
- Переименовать первую колонку выгрузки звонков `cabinet_id` → **`account_id`** и вернуть источник значения к **`id` кабинета из коннекшена** (селектор `account_id` в multi-форме; `login` или `null` в single-форме) — вместо OAuth2 `client_id`, публикуемого сейчас в 0.3.0.
- **Проблема, которую решает:** привести все Airflow-провайдеры к единому виду — колонка происхождения записи называется одинаково (`account_id`) и содержит бизнес-идентификатор кабинета, а не технический OAuth2 `client_id`.
- Это откат сути к «верной» версии (план `docs/plans/completed/20260715-add-cabinet-id-field.md`, до коммита `429468f`), но с новым именем поля `account_id`.
- Число полей записи остаётся **18**, поле — по-прежнему **первое**. Меняются только имя колонки, источник значения и допустимость `null` в single-форме.
- **Вне scope (осознанно):** имена путей/папок/GCS/S3 и id `TaskGroup` в примере DAG (`cabinet_*`, `{BASE_DIR}/{account_id}/...`) не переименовываем — это ломающее изменение путей и разрастание scope. Меняется только имя выгружаемой колонки.

## Context (from discovery)
- Файлы/компоненты:
  - `airflow_provider_avito/hooks/avito.py` — `CALL_FIELDS` (единый источник истины по именам/порядку полей), `_resolve_cabinet_id`, `_map_record`, `get_calls`, docstring `_redact`.
  - `airflow_provider_avito/operators/calls.py` — `_CSV_FIELDS = list(CALL_FIELDS)` выводится автоматически, **правок кода не требует**.
  - `examples/bq_and_s3_multi_account_dag.py` — `BQ_SCHEMA`, первый элемент `cabinet_id`.
  - Тесты: `tests/test_hook.py` (31 упоминание), `tests/test_operator.py` (34), `tests/test_example_dag_multi_account.py` (2).
  - Доки: `README.md`, `README_RU.md`, `CONTEXT.md`, `CHANGELOG.md`.
- Найденные паттерны:
  - `CALL_FIELDS` — канонический `tuple[str, ...]`; `_map_record` строит dict в этом порядке; `_CSV_FIELDS` выводится из него; порядок проверяется тестом `test_csv_fields_match_mapped_record`.
  - `test_csv_fields_match_mapped_record` создаёт хук через `AvitoHook.__new__(AvitoHook)` (без `__init__`) — `_map_record` не должен читать `self.account_id` напрямую.
  - `_ensure_credentials` / `self._credentials` — общий кэш учёток; используется `_request_calls_page` (auth). После правки `_resolve_account_id` их не использует, но они остаются нужны для auth.
- Ключевые нюансы, найденные при discovery:
  - `README.md` / `README_RU.md` строка **23** («`login` и `password` игнорируются») — надо уточнить: `login` снова читается в single-форме для `account_id`, но по-прежнему **не** участвует в аутентификации.
  - `README.md` / `README_RU.md` строка **47** (note: «`cabinet_id` — это `client_id`, он **отличается** от `account_id` путей/таблиц») — после переименования это примечание становится ложным: колонка теперь **и есть** `account_id` и в multi-форме **совпадает** с суффиксом таблицы/именем папки. Примечание переписать/убрать.
  - `CONTEXT.md` строки 7, 28, 56, 68 — семантику `cabinet_id`/`_resolve_cabinet_id` описать заново под `account_id`/`id`.

## Development Approach
- **testing approach**: Regular (сначала код, затем тесты в той же задаче) — по конвенции репозитория.
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: каждая задача с изменением кода ОБЯЗАНА включать новые/обновлённые тесты** (Tasks 1-3). Docs-only задачи (Tasks 4-5) новых unit-тестов не заводят, но обязаны пройти регресс-гейт `pytest`
- **CRITICAL: все тесты должны проходить перед началом следующей задачи**
- **CRITICAL: обновлять этот план при изменении объёма работ**
- запускать тесты после каждого изменения
- сохранять обратную совместимость поведения single-формы (она продолжает работать: `account_id` = `login`/`null`)

## Testing Strategy
- **unit tests**: обязательны для каждой задачи.
  - `account_id` — первый ключ `_map_record` и первый элемент `CALL_FIELDS` (18 полей).
  - Резолв: multi (`account_id` задан → его значение, коннекшен не читается); single (`login` задан → `login`; `login` пуст → `None`).
  - **Error-path**: `account_id=None` и `get_connection` бросает → исключение пробрасывается (выгрузка прерывается), а не `None`.
  - **Интеграция**: `get_calls` кладёт корректный `account_id` первым ключом и вызывает `_resolve_account_id` один раз.
  - Оператор: `account_id` в JSON и CSV (первая колонка); отдельный кейс `account_id=null` в JSON.
  - `BQ_SCHEMA`: 18 полей, первый — `{"name": "account_id", "type": "STRING", "mode": "NULLABLE"}`.
- **e2e tests**: в проекте нет UI/Playwright e2e — не применимо.
- Команда тестов: `pytest`.

## Progress Tracking
- отмечать выполненное `[x]` сразу
- новые задачи — с префиксом ➕
- блокеры — с префиксом ⚠️
- держать план в синхроне с фактической работой

## Solution Overview
- Поле остаётся 18-м по составу и первым по порядку; меняются имя (`account_id`) и источник значения (`id` кабинета).
- Значение резолвится **один раз** на `get_calls` (не per-record) и передаётся в `_map_record` обязательным параметром.
- `_resolve_account_id()`:
  - `self.account_id is not None` → вернуть `self.account_id` (коннекшен не читается);
  - иначе прочитать коннекшен и вернуть `conn.login or None`.
  - **Error policy сохраняется:** без try/except — ошибка чтения коннекшена пробрасывается и прерывает выгрузку (молчаливый `None` маскировал бы потерю происхождения).
- Оператор (`operators/calls.py`) кода не меняет — колонка обновится из `CALL_FIELDS`.

## Technical Details
- `CALL_FIELDS`: первый элемент `"cabinet_id"` → `"account_id"` (кортеж 18 полей). Комментарий над кортежем переписать: значение — `id` кабинета (multi = `account_id`-селектор, single = `login`, иначе `null`), а не OAuth2 `client_id`.
- `_resolve_cabinet_id` → `_resolve_account_id`, тип `str | None`, логика версии A (см. Solution Overview). Больше не вызывает `_ensure_credentials`.
- `_map_record(self, raw, cabinet_id)` → параметр и ключ `account_id`; `"account_id": account_id` — первый ключ; тип `str | None`.
- `get_calls`: `cabinet_id = self._resolve_cabinet_id()` → `account_id = self._resolve_account_id()`.
- docstring `_redact`: убрать заметку «`client_id` публикуется как `cabinet_id`» — `client_id` больше не попадает в выгрузку.
- Значение пишется как есть (без санитайза, кроме уже применяемого к `account_id`-селектору). В JSON `null` при отсутствии; в CSV — пустая строка (штатное поведение `csv.DictWriter` для `None`).
- CHANGELOG: секция `[0.3.1]`, дата 2026-07-22 (патч — «вернули правильное поведение»).

## What Goes Where
- **Implementation Steps** (`[ ]`): код, тесты, пример DAG, доки, CHANGELOG.
- **Post-Completion** (без чекбоксов): ручная проверка на реальном коннекшене обеих форм; обновление потребляющих DAG/схем BQ у пользователя; решение о релизе тега.

## Implementation Steps

### Task 1: Ядро — переименование и откат логики в `hooks/avito.py`

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] `CALL_FIELDS`: первый элемент `"cabinet_id"` → `"account_id"`; переписать комментарий над кортежем (значение = `id` кабинета, не `client_id`)
- [x] переименовать `_resolve_cabinet_id` → `_resolve_account_id`, тип `str | None`, вернуть логику: `account_id` задан → его значение; иначе `conn.login or None`; без try/except; обновить docstring
- [x] `_map_record`: параметр и ключ → `account_id` (`"account_id"` первым ключом, тип `str | None`)
- [x] `get_calls`: заменить вызов и переменную на `account_id = self._resolve_account_id()`
- [x] docstring `_redact`: убрать заметку про публикацию `client_id` как `cabinet_id`
- [x] обновить docstrings, где grep по `cabinet_id` не поймает семантику: `_ensure_credentials` (~стр. 339 — убрать «Shared by `_resolve_cabinet_id`...», т.к. резолв больше его не использует), `get_calls` (~стр. 439-441 — не «the account's `client_id`», а `id`/`login`), `_map_record` (~стр. 359-363 — имя `account_id`)
- [x] **rename**: класс `TestResolveCabinetId` (test_hook.py:322) → `TestResolveAccountId` (CamelCase, grep Task 6 его не ловит)
- [x] **rework значения** резолв-тестов `TestResolveCabinetId` под новую семантику: `test_multi_form_returns_selected_account_client_id` → multi возвращает селектор `account_id` (`"acc2"`, не `"c2"`); `test_single_form_returns_top_level_client_id` → single возвращает `login` (или `None`, если `login` пуст), не `client_id`; `test_connection_error_propagates` — оставить (проброс при `get_connection`), сверить
- [x] **rework интеграционных тестов `TestGetCalls`** (test_hook.py:376) под новые ожидания `get_calls`: `test_cabinet_id_is_client_id`, `test_cabinet_id_from_single_form_client_id`, `test_cabinet_id_from_multi_form_client_id` (стр. 493/507/520) → значения: multi = `"acc2"`, single с `login` = `login`, single без `login` = `None`; проверить, что `account_id` — первый ключ и `_resolve_account_id` вызван один раз
- [x] **rework тестов `TestMapRecord`** (test_hook.py:253): `test_call_fields_starts_with_cabinet_id` и `test_cabinet_id_is_required_argument` → имя ключа/параметра `account_id`, первый ключ `account_id`
- [x] **delete** устаревшие тесты семантики 0.3.0: `test_missing_credentials_raises` (резолв больше не валидирует учётки — ошибка всплывает позже в `_request_calls_page`) и `test_non_string_client_id_coerced_to_str` (нет `str()`-коэрсии `client_id`)
- [x] **delete** `test_connection_read_once_shared_cache` (test_hook.py:549) — тест проверял инвариант общего кэша `self._credentials` между резолвом и `_request_calls_page`, которого больше нет (резолв делает отдельный `get_connection` в single-форме). Функциональное поведение уже покрыто value/error-тестами выше — новый cache-тест не заводим
- [x] сверить/переименовать `test_resolve_cabinet_id_called_once` (test_hook.py:564) → `_resolve_account_id` вызван один раз; добавить кейс single-форма без `login` → `None`
- [x] `test_connection_error_aborts_get_calls` (test_hook.py:581): обновить docstring (при новой логике single-форма падает не в резолве через `_get_credentials`, а позже в `_request_calls_page`); **добавить** явный resolve-level error-path тест — single-форма, `get_connection` бросает во время `_resolve_account_id` → исключение пробрасывается из `get_calls`, `_make_request` не вызван
- [x] для login-present кейса single-формы: хелпер `_make_hook` (test_hook.py:24) не задаёт `login` — расширить его (или собрать `Connection(..., login=...)` прямо в тесте), чтобы кейс `account_id = login` реально проверялся
- [x] запустить `pytest tests/test_hook.py` — должны пройти перед следующей задачей

### Task 2: Пример DAG — `BQ_SCHEMA`

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] `BQ_SCHEMA`: первый элемент → `{"name": "account_id", "type": "STRING", "mode": "NULLABLE"}` (всего 18 полей)
- [x] обновить `tests/test_example_dag_multi_account.py`: проверка первого элемента `BQ_SCHEMA` = `account_id` (тест `test_bq_schema_has_18_fields`, стр. 118 — обновить и **docstring** «cabinet_id first» → «account_id first»)
- [x] запустить `pytest tests/test_example_dag_multi_account.py` — должны пройти перед следующей задачей

### Task 3: Тесты оператора

**Files:**
- Modify: `tests/test_operator.py`

- [x] переименовать хелпер-параметр `_make_record(..., cabinet_id=...)` (test_operator.py:36, ключ dict и параметр) → `account_id`, обновить все вызовы
- [x] обновить `test_csv_fields_match_mapped_record` и проверки JSON/CSV: первая колонка `account_id` (тесты `test_operator_json_cabinet_id_null`, `test_operator_csv_cabinet_id_none_empty`, `test_snapshot_ts_keeps_cabinet_id_first` — переименовать и сверить assert'ы)
- [x] обновить/добавить кейс `account_id=null` в JSON (single-форма без `login`)
- [x] запустить `pytest tests/test_operator.py` — должны пройти перед следующей задачей

### Task 4: Документация

**Files:**
- Modify: `README.md`
- Modify: `README_RU.md`
- Modify: `CONTEXT.md`

- [x] `README.md`/`README_RU.md`: таблица полей (стр. ~95) — `cabinet_id` → `account_id`, семантика = `id` кабинета (`account_id`-селектор / `login`), не `client_id`
- [x] `README.md`/`README_RU.md` строка 47: переписать/убрать note — колонка теперь `account_id` и в multi-форме **совпадает** с именем папки/суффиксом таблицы
- [x] `README.md`/`README_RU.md` строка 23: уточнить — `login` читается в single-форме для `account_id`, но **не** участвует в аутентификации
- [x] `CONTEXT.md` (стр. 7, 28, 56, 68): описать `account_id`/`_resolve_account_id` заново (значение = `id`/`login`, single-форма допускает `null`); отметить, что в single-форме резолв делает отдельный `get_connection` (не делит кэш `self._credentials` с auth)
- [x] проверить, что в доках не осталось упоминаний `cabinet_id` (`grep -rn cabinet_id README.md README_RU.md CONTEXT.md`)
- [x] новых unit-тестов задача не требует (docs-only); запустить `pytest` — регресс-гейт, набор должен остаться зелёным

### Task 5: CHANGELOG

**Files:**
- Modify: `CHANGELOG.md`

- [x] добавить секцию `## [0.3.1] - 2026-07-22` с подразделом **`### Fixed`** (патч — «вернули правильное поведение»): колонка переименована `cabinet_id` → `account_id`; значение = `id` кабинета (multi = `account_id`-селектор, single = `login` или `null`), а не OAuth2 `client_id`; `client_id` больше не публикуется
- [x] в тексте секции — **явный breaking-change callout** для тех, кто уже принял 0.3.0: колонка `cabinet_id` исчезает, появляется `account_id` с другим значением → обновить схемы BQ/маппинги (версия остаётся 0.3.1 — осознанное решение владельца)
- [x] существующую секцию `## [0.3.0] - 2026-07-21` **не трогать** — это выпущенная история (описывает прежнее `cabinet_id`=`client_id`)
- [x] новых unit-тестов задача не требует (docs-only); запустить `pytest` — регресс-гейт

### Task 6: Проверка критериев приёмки
- [x] проверить, что все требования из Overview реализованы (имя `account_id`, значение = `id`, single = `login`/`null`, поле первое, 18 полей) — `CALL_FIELDS[0]=="account_id"`, `len==18`; `_resolve_account_id`: multi → селектор, single → `conn.login or None`; `_map_record` ставит `account_id` первым ключом; `BQ_SCHEMA[0]=="account_id"`
- [x] проверить edge-cases (single без `login` → `null`; ошибка чтения коннекшена → проброс) — `return conn.login or None` даёт `None`; `_resolve_account_id` без try/except → ошибка `get_connection` пробрасывается (не молчаливый `None`)
- [x] `grep -rniE "cabinet[_ ]?id" airflow_provider_avito examples tests README.md README_RU.md CONTEXT.md` — чисто (exit 1). Найден и исправлен один остаток: описательный «Cabinet id» в README.md:95 → «The cabinet's business identifier» (RU-версия уже была «Идентификатор кабинета»). `cabinet_{account_id}` (TaskGroup id) — вне scope и по шаблону не ловится
- [x] запустить полный набор: `pytest` — 91 passed
- [x] e2e — не применимо (нет UI/Playwright-тестов в проекте)

### Task 7: Финализация
- [x] `CLAUDE.md` в проекте отсутствует — не создавать; обновление README уже сделано в Task 4 — здесь не дублировать
- [x] переместить этот план в `docs/plans/completed/` (перенос выполнит harness после всех фаз)

## Post-Completion
*Items requiring manual intervention or external systems — no checkboxes, informational only*

**Manual verification:**
- ручная проверка на реальном коннекшене обеих форм (multi: `account_id` = селектор; single: `login` → `login`, без `login` → `null`)

**External system updates:**
- потребляющие DAG/схемы BQ у пользователя: колонка `cabinet_id` заменяется на `account_id` с другим значением — обновить DDL/маппинги (актуально для тех, кто уже принял 0.3.0)
- решение о номере релиза и создании тега (публикация через `publish.yml` по тегу)
