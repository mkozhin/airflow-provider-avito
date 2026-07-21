# cabinet_id from client_id (real identifier, not invented label)

## Overview
- Изменить **источник значения** поля `cabinet_id`: вместо придуманного пользователем ярлыка (`account_id` в multi-форме / `login` в single-форме) класть **реальный `client_id`** того аккаунта, чьи данные выгружаются.
- `client_id` — OAuth2-идентификатор, выданный Avito, **всегда присутствующий** (без него аутентификация невозможна). Это делает `cabinet_id`:
  - **однозначным** — реальное значение из конфигурации, а не выдуманное имя;
  - **никогда не `null`** — если `client_id` отсутствует, `_get_credentials` бросает исключение и выгрузка прерывается (записи без происхождения не пишутся).
- **Допущение проекта (зафиксировано):** `client_id` считаем **уникальным и стабильным идентификатором кабинета 1:1** — один кабинет = одна пара `client_id/secret`. Формально OAuth2 `client_id` идентифицирует регистрацию клиента, а не resource owner (RFC 6749 §2.2), но для практики Avito CPA это допущение принято сознательно. Если оно нарушится (несколько регистраций на один кабинет / переиздание креды) — `cabinet_id` может разойтись; тогда потребуется настоящий Avito account id из API. Это осознанный риск, не блокер.
- **Публикация `client_id`:** значение `client_id` из connection `extra` **попадает в выходные данные** (JSON/CSV/BQ/S3) как `cabinet_id`. Это допустимо: `client_id` — публичная половина OAuth2 (секрет — только `client_secret`). `_redact` (маскировка в **логах**) не меняется — логи и данные это разные каналы; доки приводятся в соответствие (Task 2).
- **`login` больше не используется** для `cabinet_id` — возвращаем исходный контракт «`login` и `password` игнорируются».
- `account_id` оператора остаётся **только селектором аккаунта** в multi-форме (и ключом для путей файлов `{base_dir}/{account_id}/...`) — на значение `cabinet_id` он больше не влияет напрямую.
- Побочно чинит две находки код-ревью: **№1** (двойное чтение connection в single-форме — теперь `client_id` берётся из тех же кэшированных креды) и **№4** (перегрузка стандартного поля `login`).

## Context (from discovery)
- Работа поверх уже реализованного поля `cabinet_id` (18 полей в `CALL_FIELDS`) на ветке `add-cabinet-id-field`.
- Файлы/компоненты:
  - `airflow_provider_avito/hooks/avito.py` — `_resolve_cabinet_id` (текущая логика `account_id` → `conn.login` → `None`), `_get_credentials` (уже возвращает `(client_id, client_secret)` для single и multi формы), `get_calls`, кэш `self._credentials`.
  - `tests/test_hook.py` — класс `TestResolveCabinetId` (тесты `test_account_id_takes_priority_without_reading_connection`, `test_login_used_when_account_id_none`, `test_none_when_account_id_none_and_login_absent`, `test_none_when_account_id_none_and_login_empty`, `test_connection_error_propagates`); `TestGetCalls` (`test_cabinet_id_in_record_from_account_id`, `test_cabinet_id_from_login`, `test_cabinet_id_none_from_missing_login`, `test_resolve_cabinet_id_called_once`, `test_connection_error_aborts_get_calls`); хелпер `_make_hook_with_token` мокает `_get_credentials` → `("cid", "csec")`.
  - `tests/test_operator.py` — хелпер `_make_record` (`cabinet_id` как плейсхолдер) и mapper-тесты `_map_record(raw, None)` / `(raw, "acc1")` — от резолвинга не зависят, менять не требуется. Тесты `test_operator_json_cabinet_id_null` и `test_operator_csv_cabinet_id_none_empty` **оставляем намеренно**: они проверяют контракт writer'а оператора для `None`-значения независимо от резолвинга (хук теперь `None` не выдаёт, но сериализатор должен корректно обрабатывать `None`).
  - Документация: `README.md` / `README_RU.md` (строка 23 «login … ignored», подсказка про login, таблица полей), `CONTEXT.md` (термин Call, error-policy `_resolve_cabinet_id`, утверждение о `AccountCredentials`/секретах ~строка 27), `CHANGELOG.md` (секция 0.3.0).
  - `tests/test_example_dag_multi_account.py` (`test_bq_schema_has_18_fields`, проверяет первый элемент `cabinet_id` STRING/NULLABLE) — **менять не требуется**, остаётся зелёным: STRING корректен, NULLABLE осознанно терпимый (пример DAG и `BQ_SCHEMA` не меняются).
- Найденные паттерны:
  - `_get_credentials()` (`avito.py:206-228`) уже единообразно отдаёт `(client_id, client_secret)` для обеих форм connection — это готовый источник `client_id`.
  - `_request_calls_page` кэширует учётки в `self._credentials` (`if self._credentials is None: self._credentials = self._get_credentials()`). Резолвинг `cabinet_id` должен использовать **тот же** кэш, чтобы connection читался один раз.
- Тесты запускаются соседним venv: `/home/mgcom/mkozhin/airflow-provider-cian/.venv/bin/python -m pytest` (в проекте нет своего venv; `airflow_provider_avito/_version.py` gitignored).

## Development Approach
- **testing approach**: Regular (сначала код, затем тесты в той же задаче)
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: каждая задача с изменением кода ОБЯЗАНА включать новые/обновлённые тесты**
- **CRITICAL: все тесты должны проходить перед началом следующей задачи**
- **CRITICAL: обновлять этот файл плана при изменении объёма работ**
- Обратная совместимость: значение `cabinet_id` **меняется намеренно** (было имя-ярлык → стало `client_id`). Это осознанное изменение поведения ещё не выпущенной версии `0.3.0` (не выходило в релиз), поэтому breaking-change для внешних потребителей нет — но CHANGELOG 0.3.0 надо переписать под новый смысл.

## Testing Strategy
- **unit tests** (`tests/test_hook.py`):
  - `_resolve_cabinet_id` возвращает `client_id` выбранного аккаунта: single-форма → верхнеуровневый `client_id`; multi-форма (`account_id` задан) → `client_id` этого аккаунта.
  - Никогда не `None`: отсутствие/некорректность креды → `_get_credentials` бросает → `_resolve_cabinet_id` пробрасывает (выгрузка прерывается).
  - **Тип `str` гарантирован:** `_resolve_cabinet_id` приводит значение через `str(...)`; тест с нестроковым `client_id` (напр. число) в `extra` → `cabinet_id` строковый.
  - **Кэш (сквозной, без мока `_request_calls_page`):** отдельный тест — замокать только `_make_request` (пустая страница), вызвать `get_calls`, проверить, что `_get_credentials` (или `get_connection`) вызван **ровно один раз** за весь `get_calls`. Это доказывает, что `_resolve_cabinet_id` и реальный `_request_calls_page` делят один `self._credentials` (иначе регрессия двойного чтения вернётся незамеченной).
  - `get_calls` штампует `client_id` в каждую запись первым ключом; `_resolve_cabinet_id` вызывается один раз, не per-record; ошибка чтения connection прерывает выгрузку.
  - Удалить неактуальные login/None-кейсы.
- **Граница non-null (зафиксировать явно):** гарантию «`cabinet_id` не `null`» даёт **`get_calls`** (реальный источник записей). Низкоуровневый `_map_record` и writer оператора остаются **терпимыми к `None`** как общий сериализатор — поэтому сигнатура `_map_record(..., cabinet_id: str | None)`, null-тесты writer'а и `BQ_SCHEMA` mode `NULLABLE` **сохраняются намеренно** (не противоречие, а разделение «инвариант источника» vs «терпимый writer»).
- **e2e tests**: в проекте нет — не применимо.
- Команда: каноническая `python -m pytest` из корня репозитория. Локально в этом окружении нет своего venv, поэтому используется соседний: `/home/mgcom/mkozhin/airflow-provider-cian/.venv/bin/python -m pytest` (сноска для запуска здесь; `airflow_provider_avito/_version.py` gitignored).

## Progress Tracking
- отмечать `[x]` сразу; новые задачи — `➕`; блокеры — `⚠️`; держать план в синхроне.

## Solution Overview
- `_resolve_cabinet_id` меняется на: вернуть `client_id` из кэшированных креды.
  ```python
  def _resolve_cabinet_id(self) -> str:
      if self._credentials is None:
          self._credentials = self._get_credentials()
      return str(self._credentials[0])  # client_id — реальный идентификатор кабинета
  ```
  - Тип возврата — `str` (не `str | None`): значение всегда есть.
  - `str(...)` гарантирует строку, даже если в `extra` положили нестроковый `client_id` (`_get_credentials` проверяет только truthiness, не тип). Это идиоматично — `_map_record` уже приводит `id`/`item_id` через `str(...)`; согласуется с BQ `STRING`.
  - Работает одинаково для single/multi (обе формы проходят через `_get_credentials`, `account_id` там уже учитывается как селектор).
  - Кэш `self._credentials` общий с `_request_calls_page` → connection читается один раз за `get_calls`.
  - Без try/except — исключение `_get_credentials` (нет client_id/secret, аккаунт не найден) пробрасывается и прерывает выгрузку. Провенанс не бывает пустым.
- `get_calls` не меняет вызов (`cabinet_id = self._resolve_cabinet_id()`), только docstring уточняется (client_id).
- `_map_record` **не трогаем**: сигнатура `(self, raw, cabinet_id: str | None)` остаётся — mapper принимает готовое значение; тесты, дёргающие его с `None` как плейсхолдером порядка полей, продолжают работать.
- `login` убираем из логики целиком; документацию «login игнорируется» возвращаем.

## Technical Details
- `_resolve_cabinet_id` — новая реализация (см. выше), тип `-> str`, значение через `str(...)`, docstring переписать (источник = client_id, кэш, «никогда не null», гарантия `str`, error policy).
- `_redact` (`avito.py:98`) **не трогаем** — маскировка `client_id`/`client_secret` в логах остаётся; публикация `client_id` в данные — отдельный канал. В доках это явно разграничивается (Task 2).
- Комментарий над `CALL_FIELDS` (`avito.py:23-24`) сейчас описывает старую логику `account_id`/`login`/`null` — переписать на «`cabinet_id` = `client_id` кабинета, всегда присутствует».
- `get_calls` docstring — заменить строку про «resolved once … stamped» на формулировку про `client_id`.
- Значение пишется как есть (client_id — непрозрачная строка Avito, без санитайза).
- Формат вывода не меняется: `cabinet_id` первым в JSON и CSV; тип STRING в `BQ_SCHEMA` уже корректен — правок примера DAG не требуется.
- Документация:
  - `README.md:23` / `README_RU.md:23` → вернуть «Only the **Extra** field is used. `login` and `password` are ignored.» / «Используется только поле **Extra**. Поля `login` и `password` игнорируются.»
  - Удалить добавленные ранее подсказки «Set the connection's `login` …» / «Укажите в поле `login` …» в обоих README.
  - Строка таблицы `cabinet_id`: описание → «Avito `client_id` of the cabinet (from connection `extra`)» / «`client_id` кабинета из connection `extra`».
  - `CONTEXT.md`: термин **Call** — «First field is `cabinet_id` — the account's `client_id` (always present)»; строка error-policy `_resolve_cabinet_id` — «returns the account's `client_id` via `_get_credentials` (cached, one connection read); missing credentials raise and abort — cabinet_id is never null».
  - `CHANGELOG.md` секция `## [0.3.0] - Unreleased` — переписать `### Added`: `cabinet_id` = `client_id` кабинета, всегда заполнен, `login` не используется; поле по-прежнему первое (порядок/число полей изменились относительно 0.2.x).

## What Goes Where
- **Implementation Steps** (`[ ]`): изменения кода, тестов, документации, CHANGELOG.
- **Post-Completion** (без чекбоксов): ручная проверка на реальном connection; потребители, которые уже завязались на прежнее (ярлычное) значение `cabinet_id` из ветки, если такие есть; тег/релиз `0.3.0`.

## Implementation Steps

### Task 1: Переключить `_resolve_cabinet_id` на `client_id` (код + тесты хука)

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] заменить тело `_resolve_cabinet_id` на возврат `client_id` из кэшированных креды (`if self._credentials is None: self._credentials = self._get_credentials(); return str(self._credentials[0])`); тип `-> str`; `str(...)` для гарантии строки; переписать docstring (источник = client_id, общий кэш, «никогда не null», гарантия `str`, error policy без try/except)
- [x] обновить комментарий над `CALL_FIELDS` (`avito.py:23-24`), который всё ещё описывает старую логику «account_id … else login … else null» → переписать на «`cabinet_id` первым: это `client_id` кабинета (всегда присутствует)»
- [x] обновить docstring `get_calls` — формулировка про разрешение `client_id` один раз перед циклом
- [x] `TestResolveCabinetId`: удалить login/None-кейсы (`test_login_used_when_account_id_none`, `test_none_when_account_id_none_and_login_absent`, `test_none_when_account_id_none_and_login_empty`); переписать `test_account_id_takes_priority_without_reading_connection` → multi-форма возвращает `client_id` выбранного аккаунта; добавить single-форма → верхнеуровневый `client_id`
- [x] `TestResolveCabinetId`: сохранить `test_connection_error_propagates` (ошибка `get_connection`/`_get_credentials` пробрасывается); добавить кейс «нет client_id/secret → `_get_credentials` кидает → `_resolve_cabinet_id` кидает»; добавить кейс нестрокового `client_id` в `extra` (напр. число) → `cabinet_id` строковый (`isinstance(..., str)`)
- [x] **сквозной тест общего кэша** (`TestGetCalls`, без мока `_request_calls_page`): замокать только `_make_request` пустой страницей, вызвать `get_calls`, проверить `_get_credentials.assert_called_once()` (или `get_connection` один раз) — доказывает, что `_resolve_cabinet_id` и реальный `_request_calls_page` делят один `self._credentials` (защита от возврата регрессии двойного чтения)
- [x] `TestGetCalls`: переписать `test_cabinet_id_in_record_from_account_id` → убрать теперь-инертную установку `hook.account_id` (при мокнутом `_get_credentials` она ни на что не влияет), переименовать (напр. `test_cabinet_id_is_client_id`), проверять `cabinet_id == "cid"` (мок `_make_hook_with_token`) и что это первый ключ; заменить `test_cabinet_id_from_login` на single-форма → `client_id`; удалить `test_cabinet_id_none_from_missing_login` (значение больше не бывает `None`); сохранить `test_resolve_cabinet_id_called_once`
- [x] **адаптировать `test_connection_error_aborts_get_calls`**: сейчас он мокает `get_connection` с исключением, но новый резолвинг идёт через `_get_credentials` (в `_make_hook_with_token` он замокан и возвращает кортеж) — ошибка не выстрелит. Переписать так, чтобы исключение бросал именно путь резолвинга: `hook._get_credentials = MagicMock(side_effect=AirflowException(...))` (или `AirflowNotFoundException`), и проверить, что `get_calls` пробрасывает и не уходит в сетевой запрос
- [x] запустить тесты — должны пройти до следующей задачи

### Task 2: Обновить документацию и CHANGELOG

**Files:**
- Modify: `README.md`
- Modify: `README_RU.md`
- Modify: `CONTEXT.md`
- Modify: `CHANGELOG.md`

- [x] `README.md`: строку 23 вернуть к «Only the **Extra** field is used. `login` and `password` are ignored.»; удалить подсказку «Set the connection's `login` to a cabinet identifier …»; в таблице полей описание `cabinet_id` → «Avito `client_id` of the cabinet (from connection `extra`) — note: this value appears in the output records»
- [x] `README_RU.md`: строку 23 вернуть к «Используется только поле **Extra**. Поля `login` и `password` игнорируются.»; удалить подсказку «Укажите в поле `login` …»; описание `cabinet_id` → «`client_id` кабинета из connection `extra` — значение попадает в выходные записи»
- [x] `CONTEXT.md`: обновить термин **Call** (первое поле `cabinet_id` = `client_id`, всегда присутствует) и строку error-policy `_resolve_cabinet_id` (возвращает `client_id` через `_get_credentials`, кэш/одно чтение, отсутствие креды → исключение, никогда не null)
- [x] `CONTEXT.md`: **согласовать границу конфиденциальности** — уточнить утверждение о `AccountCredentials` («Never returned to external callers — secrets must not leak», ~строка 27): `client_id` теперь **публикуется** как `cabinet_id` — это допустимо, т.к. `client_id` — публичная половина OAuth2; **секретом остаётся только `client_secret`**, он наружу не попадает. (`_redact` в CONTEXT.md не документирован — его роль маскировки в **логах** упомянуть как контекст, а не как редактируемую секцию; сам код `_redact` не меняем.)
- [x] `CHANGELOG.md`: переписать `### Added` в `## [0.3.0] - Unreleased` — `cabinet_id` = `client_id` кабинета (реальный идентификатор из `extra`), всегда заполнен, `login` не используется; поле первое, число полей 17→18; **не трогать** историческую строку 0.2.1
- [x] `README.md`/`README_RU.md` + CHANGELOG: одной строкой отметить, что в **multi-форме** `cabinet_id` — это `client_id` аккаунта, и он **отличается** от `account_id`, которым именуются пути файлов/GCS/S3 и суффиксы BQ-таблиц (в примере DAG `{BASE_DIR}/{account_id}/...`, `{BQ_TABLE}_{account_id}`) — чтобы потребитель не ожидал совпадения колонки `cabinet_id` с именем таблицы/папки
- [x] docs-only — новых code-тестов нет; для регресс-гейта запустить `pytest` (должен остаться зелёным)

### Task 3: Verify acceptance criteria
*Задача проверки — новых тестов не пишет; прогоняет существующие и сверяет критерии.*
- [x] `cabinet_id` = `client_id` в single- и multi-форме; первым ключом в JSON и CSV; никогда не `null`; строкового типа; ошибка чтения connection прерывает выгрузку — подтверждено: `_resolve_cabinet_id` возвращает `str(self._credentials[0])` (client_id), `-> str`; `_CSV_FIELDS = list(CALL_FIELDS)` и `CALL_FIELDS[0] == "cabinet_id"`; тесты `test_multi_form_returns_selected_account_client_id`, `test_single_form_returns_top_level_client_id`, `test_non_string_client_id_coerced_to_str`, `test_connection_error_propagates` зелёные
- [x] `login` нигде не участвует в резолвинге `cabinet_id` (grep по `conn.login` в `airflow_provider_avito/`) — grep `conn.login\|\.login` → 0 совпадений (exit 1)
- [x] connection читается один раз за `get_calls` (сквозной тест кэша зелёный) — `test_connection_read_once_shared_cache` (`_get_credentials.assert_called_once()`) зелёный
- [x] доки согласованы: `client_id`-as-cabinet_id отражён, граница конфиденциальности зафиксирована в CONTEXT.md, `_redact` не изменён — README/README_RU строка 23 «login … ignored», таблица `cabinet_id` = client_id; CONTEXT.md строки 28-31 фиксируют публикацию client_id / секрет только client_secret; код `_redact` (avito.py:98-106) без изменений
- [x] запустить полный набор: `python -m pytest` (в этом окружении — `/home/mgcom/mkozhin/airflow-provider-cian/.venv/bin/python -m pytest`) — 91 passed
- [x] e2e тестов в проекте нет — пропустить (не применимо)

### Task 4: [Final] Финальная сверка и завершение плана
*Финальная задача — новых code-тестов нет.*
- [x] финально сверить README.md / README_RU.md / CONTEXT.md / CHANGELOG.md на согласованность (нет остаточных упоминаний `login`-as-cabinet_id) — подтверждено: единственные упоминания `login` — контракт «`login` and `password` are ignored» (README:23/README_RU:23); `cabinet_id` везде описан как `client_id` кабинета (README/README_RU таблица + note про отличие от `account_id`, CONTEXT.md термин Call и error-policy `_resolve_cabinet_id`, CHANGELOG 0.3.0)
- [x] финальный регресс-гейт: `python -m pytest` зелёный — 91 passed
- [x] `CLAUDE.md` в проекте нет — не создавать — подтверждено: файл отсутствует, не создавался
- [x] переместить этот план в `docs/plans/completed/` (move deferred to orchestrator after all phases — not moved by this agent)

## Post-Completion
*Items requiring manual intervention or external systems — no checkboxes, informational only*

**Manual verification** (если применимо):
- прогнать оператор на реальном connection (single и multi формы) и убедиться, что `cabinet_id` в записях равен ожидаемому `client_id` и заполнен всегда.

**External system updates** (если применимо):
- если какие-то потребители уже успели завязаться на прежнее (ярлычное) значение `cabinet_id` из ветки `add-cabinet-id-field` — учесть смену значения на `client_id`.
- тег/релиз `0.3.0` (версия остаётся `0.3.0`, меняется лишь семантика поля).
