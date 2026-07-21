# Add `cabinet_id` field to call exports

## Overview
- Добавить в каждую запись звонка новое поле **`cabinet_id`** — идентификатор кабинета Avito, к которому относится звонок.
- Поле должно выгружаться и в **JSON**, и в **CSV**, и стоять **первым** — перед уже существующим полем `id`.
- Значение `cabinet_id`:
  - если у оператора задан `account_id` (мультиаккаунтная форма connection) → `cabinet_id = account_id`;
  - иначе (одиночная форма, `account_id = None`) → берётся стандартное поле connection **`login`**;
  - если и `login` пуст → `cabinet_id = null` (JSON) / пустая строка (CSV).
- Проблема, которую решает: сейчас при сборе данных из нескольких кабинетов в один файл/таблицу невозможно определить, какому кабинету принадлежит запись. `cabinet_id` делает происхождение записи явным.

## Context (from discovery)
- Файлы/компоненты:
  - `airflow_provider_avito/hooks/avito.py` — `CALL_FIELDS` (единый источник истины по именам и порядку полей, сейчас 17 полей), `AvitoHook._map_record`, `AvitoHook.get_calls`.
  - `airflow_provider_avito/operators/calls.py` — `_CSV_FIELDS = list(CALL_FIELDS)` (выводится автоматически), запись JSON/CSV. **Правок кода не требует** — колонка появится сама из `CALL_FIELDS`.
  - `examples/bq_and_s3_multi_account_dag.py` — `BQ_SCHEMA` (17 полей, дублирует порядок `_map_record`).
  - Тесты: `tests/test_operator.py` (`test_csv_fields_match_mapped_record` — сверяет ключи `_map_record` с `CALL_FIELDS`), `tests/test_hook.py`, `tests/test_example_dag_multi_account.py` (`test_bq_schema_has_17_fields`).
  - Документация: `README.md`, `README_RU.md` (оба «17 fields / 17 полей»), `CONTEXT.md` (упоминания «17»), `CHANGELOG.md`.
- Найденные паттерны:
  - `CALL_FIELDS` — канонический упорядоченный `tuple[str, ...]`; `_map_record` строит dict в этом порядке; `_CSV_FIELDS` выводится из него. Порядок полей проверяется тестом.
  - `test_csv_fields_match_mapped_record` создаёт хук через `AvitoHook.__new__(AvitoHook)` (без `__init__`), поэтому `_map_record` **не должен** напрямую читать `self.account_id` — иначе `AttributeError`.
- Зависимости: `account_id` уже прокидывается оператором в хук (`AvitoHook(avito_conn_id=..., account_id=...)`). Значение `cabinet_id` доступно на уровне хука.

## Development Approach
- **testing approach**: Regular (сначала код, затем тесты в той же задаче)
- **ВНИМАНИЕ (разворот задокументированного контракта):** сейчас README (стр. 23 EN/RU) заявляет «`login` и `password` игнорируются». Мы **осознанно** начинаем читать `conn.login` для `cabinet_id` в одиночной форме. `login` по-прежнему **не** участвует в аутентификации (учётки только из `extra`) — но перестаёт быть «полностью игнорируемым». Строка 23 в обоих README обязательно обновляется (Task 5).
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: каждая задача ОБЯЗАНА включать новые/обновлённые тесты** для изменений кода в этой задаче
- **CRITICAL: все тесты должны проходить перед началом следующей задачи**
- **CRITICAL: обновлять этот файл плана при изменении объёма работ**
- запускать тесты после каждого изменения
- сохранять обратную совместимость поведения single-формы connection (она продолжает работать, `cabinet_id` просто становится `login`/null)

## Testing Strategy
- **unit tests**: обязательны для каждой задачи.
  - `cabinet_id` присутствует первым ключом в `_map_record`.
  - `CALL_FIELDS` содержит 18 полей, `cabinet_id` — первый.
  - Разрешение `cabinet_id`: `account_id` задан → его значение; `account_id=None` + `login` задан → `login`; `account_id=None` + `login` пуст → `None`.
  - **Error-path**: `account_id=None` и `get_connection` бросает исключение → оно пробрасывается (выгрузка прерывается), а не превращается в `None`.
  - **Интеграция**: `get_calls` с замоканным `_request_calls_page` кладёт корректный `cabinet_id` в итоговую запись (первым ключом) и вызывает `_resolve_cabinet_id` один раз.
  - Оператор пишет `cabinet_id` в JSON и в CSV (первая колонка); отдельно проверяется JSON-случай `cabinet_id=null`.
  - `BQ_SCHEMA` в примере: 18 полей, первый элемент полностью равен `{"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}`.
- **e2e tests**: в проекте нет UI/Playwright e2e — не применимо.
- Команда тестов: `pytest` (см. Task проверки).

## Progress Tracking
- отмечать выполненное `[x]` сразу
- новые задачи — с префиксом ➕
- блокеры — с префиксом ⚠️
- держать план в синхроне с фактической работой

## Solution Overview
- `cabinet_id` становится 18-м полем модели звонка и первым по порядку в `CALL_FIELDS`.
- Значение разрешается **один раз на вызов `get_calls`** (не per-record, чтобы не читать connection на каждую запись) и передаётся в `_map_record` обязательным параметром.
- `_map_record(self, raw, cabinet_id)` кладёт `cabinet_id` первым ключом. Аргумент **обязательный** (без дефолта) — контракт остаётся строгим, а пропущенная проводка из `get_calls` не маскируется. Существующие тесты, дёргающие `_map_record` напрямую (через `AvitoHook.__new__`), обновляются так, чтобы явно передавать значение (`None` или конкретный id).
- Разрешение значения: helper `_resolve_cabinet_id()`:
  - `self.account_id is not None` → вернуть `self.account_id` (connection не читается);
  - иначе прочитать connection и вернуть `conn.login or None` (пустой/отсутствующий `login` → `None` — это штатный случай, а не ошибка).
  - **Error policy:** исключение при чтении connection **НЕ** глушится — оно пробрасывается и прерывает выгрузку. Catch-all по образцу `get_accounts` здесь неприменим: тот catch-all существует ради безопасного импорта DAG (зафиксировано отдельной error policy в `CONTEXT.md`), а здесь молчаливый `None` вернул бы записи без установленного происхождения — ровно ту проблему, которую поле призвано решить.
- Оператор (`operators/calls.py`) не меняется: `_CSV_FIELDS` и JSON-запись получают новое поле автоматически из `CALL_FIELDS`.

## Technical Details
- `CALL_FIELDS`: вставить `"cabinet_id"` первым элементом кортежа (перед `"id"`). Итого 18 полей.
- `_map_record`: сменить сигнатуру на `def _map_record(self, raw: dict, cabinet_id: str | None) -> dict:` (аргумент обязательный, без дефолта); в возвращаемом dict `"cabinet_id": cabinet_id` — **первым** ключом, далее без изменений.
- `_resolve_cabinet_id(self) -> str | None`: приоритет `self.account_id`; иначе `conn = self.get_connection(self.avito_conn_id)` и `return conn.login or None`. **Без** try/except — исключение чтения connection пробрасывается наружу.
- `get_calls`: в начале (один раз на вызов метода) вычислить `cabinet_id = self._resolve_cabinet_id()`; в цикле вызывать `self._map_record(raw, cabinet_id)`.
- Значение `cabinet_id` пишется как есть (без санитайза), симметрично тому, как `account_id`/`login` заданы пользователем.
- Формат вывода: в JSON `null` при отсутствии; в CSV — пустая строка (стандартное поведение `csv.DictWriter` для `None`).
- `BQ_SCHEMA` (пример): добавить `{"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}` первым.
- CHANGELOG: новая секция версии (additive + смена порядка/числа полей → минорный бамп, `0.3.0`).

## What Goes Where
- **Implementation Steps** (`[ ]`): изменения кода, тестов, документации, примера DAG, CHANGELOG.
- **Post-Completion** (без чекбоксов): ручная проверка на реальном connection обеих форм; обновление потребляющих DAG/схем BQ у пользователя; решение о номере версии/релизе.

## Implementation Steps

### Task 1: Добавить `cabinet_id` в `CALL_FIELDS` и `_map_record` (схема и mapping)

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_operator.py`
- Modify: `tests/test_hook.py`

- [x] в `CALL_FIELDS` добавить `"cabinet_id"` первым элементом (перед `"id"`); обновить комментарий над `CALL_FIELDS` (`avito.py:18-22`), где упоминается модель записи
- [x] изменить сигнатуру `_map_record` на `(self, raw, cabinet_id: str | None)` (аргумент **обязательный**, без дефолта) и добавить `"cabinet_id": cabinet_id` первым ключом возвращаемого dict; обновить docstring `_map_record` (`avito.py:328`) «17-field» → «18-field»
- [x] обновить `test_csv_fields_match_mapped_record` (`tests/test_operator.py`): вызывать `_map_record(raw, None)` явно, проверить `tuple(record.keys()) == CALL_FIELDS` c `cabinet_id` первым; добавить кейс `_map_record(raw, "acc1")` → `record["cabinet_id"] == "acc1"`
- [x] **обновить существующий `test_full_record_17_fields` (`tests/test_hook.py:248`)**: переименовать в `test_full_record_18_fields`, вызывать `_map_record(raw, None)` явно, сменить `assert len(record) == 17` → `== 18`, добавить проверку `record["cabinet_id"] is None`
- [x] добавить тест, что `CALL_FIELDS[0] == "cabinet_id"` и `len(CALL_FIELDS) == 18`
- [x] запустить тесты — должны пройти до следующей задачи

### Task 2: Разрешение `cabinet_id` (`_resolve_cabinet_id`) и проводка в `get_calls`

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить метод `_resolve_cabinet_id(self) -> str | None`: если `self.account_id is not None` → вернуть его; иначе `conn = self.get_connection(self.avito_conn_id)` и `return conn.login or None`. **Без** try/except — исключение чтения connection пробрасывается
- [x] в `get_calls` вычислить `cabinet_id = self._resolve_cabinet_id()` до цикла и передавать его в `self._map_record(raw, cabinet_id)`
- [x] тесты `_resolve_cabinet_id` (`tests/test_hook.py`): `account_id` задан → его значение (connection не читается); `account_id=None` + `login` в connection → `login`; `account_id=None` + пустой/отсутствующий `login` → `None`
- [x] **error-path тест**: `account_id=None`, `get_connection` бросает исключение → `_resolve_cabinet_id`/`get_calls` пробрасывают его (например, `pytest.raises`), а не возвращают `None`
- [x] **интеграционный тест `get_calls`**: замокать `_request_calls_page` так, чтобы вернулась страница с одним звонком; проверить, что в итоговой записи `cabinet_id` соответствует `account_id`/`login`, стоит первым ключом, и что `_resolve_cabinet_id` вызван один раз (не per-record)
- [x] запустить тесты — должны пройти до следующей задачи

### Task 3: Сквозная запись `cabinet_id` в JSON и CSV оператором

**Files:**
- Modify: `tests/test_operator.py`

- [x] проверить, что `operators/calls.py` не требует правок (колонка `cabinet_id` приходит из `_CSV_FIELDS = list(CALL_FIELDS)`)
- [x] обновить тестовый helper `_make_record` (`tests/test_operator.py:35`), чтобы он эмитил `cabinet_id` первым ключом (или строить записи явно как `{"cabinet_id": ..., **_make_record(...)}`) — иначе проверка «`cabinet_id` первым» шла бы против записи, где поля нет
- [x] добавить/расширить тест JSON-вывода: запись содержит `cabinet_id` (первым) с ожидаемым значением при заданном `account_id`
- [x] добавить JSON-тест для `cabinet_id=None`: в файле поле присутствует как `null` (первым ключом)
- [x] добавить/расширить тест CSV-вывода: заголовок начинается с `cabinet_id`, значение попадает в первую колонку; при `None` — пустая строка
- [x] проверить, что при `add_snapshot_ts=True` `snapshot_ts` по-прежнему добавляется в конец JSON, а `cabinet_id` остаётся первым
- [x] запустить тесты — должны пройти до следующей задачи

### Task 4: Обновить пример DAG (`BQ_SCHEMA`) и его тест

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [x] добавить в `BQ_SCHEMA` поле `{"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}` первым элементом
- [x] обновить комментарий «17 fields» → «18 fields» в `examples/bq_and_s3_multi_account_dag.py`
- [x] обновить `test_bq_schema_has_17_fields` (`tests/test_example_dag_multi_account.py`): проверка на 18 полей И полное совпадение первого элемента `BQ_SCHEMA[0] == {"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}` (а не только имя)
- [x] запустить тесты — должны пройти до следующей задачи

### Task 5: Обновить документацию и CHANGELOG

**Files:**
- Modify: `README.md`
- Modify: `README_RU.md`
- Modify: `CONTEXT.md`
- Modify: `CHANGELOG.md`

- [x] `README.md:89`: «17 fields» → «18 fields»
- [x] `README.md:91-107`: вставить строку `| \`cabinet_id\` | str | Avito cabinet id (`account_id`, else connection `login`, else null) |` **первой** в таблице полей (перед `id`)
- [x] `README.md:111`: «an 18th field is added» (`snapshot_ts`) → «a 19th field is added»
- [x] `README.md:23`: обновить «Only the **Extra** field is used. `login` and `password` are ignored.» — уточнить, что `login` для аутентификации не используется, но читается как `cabinet_id` в одиночной форме; `password` по-прежнему игнорируется
- [x] `README_RU.md:89`: «17 полей» → «18 полей»; строка 91-107: добавить `cabinet_id` первой строкой таблицы; строка 111: «18-е поле» → «19-е поле»; строка 23: аналогично EN обновить формулировку про `login`
- [x] `CONTEXT.md`: обновить упоминания «17» → «18» (строки про `Call` и `CALL_FIELDS`), добавить `cabinet_id` в описание модели
- [x] `CONTEXT.md`: добавить строку `_resolve_cabinet_id` в таблицу «Error policies» (стр. 56-60) с политикой «читает connection; исключения пробрасываются — молчаливый `None` нарушил бы установление происхождения записи» (контраст к catch-all у `get_accounts`)
- [x] `CHANGELOG.md`: добавить секцию `## [0.3.0] - Unreleased` с записью в `### Added` про `cabinet_id` (поле добавлено первым; изменение порядка/числа полей — учесть потребителям схем; в single-форме теперь читается `conn.login`). **Не трогать** историческую строку `CHANGELOG.md:16` про «17 полей» (описывает состояние 0.2.1)
- [x] проверить, нет ли автотестов, проверяющих текст README/CHANGELOG (grep) — при наличии обновить
- [x] это документационная задача без изменений кода — новых code-тестов нет; для регресс-гейта запустить `pytest` (должен остаться зелёным)

### Task 6: Verify acceptance criteria
*Задача проверки — новых тестов не пишет; прогоняет существующие и сверяет критерии.*
- [x] проверить, что все требования из Overview реализованы (JSON+CSV, `cabinet_id` первым, приоритет `account_id`→`login`→null, ошибка connection прерывает выгрузку) — verified in `hooks/avito.py`: `CALL_FIELDS[0]=="cabinet_id"` (18 полей), `_map_record` кладёт `cabinet_id` первым ключом, `_resolve_cabinet_id` (account_id→conn.login→None, без try/except → ошибка пробрасывается), `get_calls` резолвит один раз до цикла; JSON/CSV наследуют колонку через `_CSV_FIELDS=list(CALL_FIELDS)`
- [x] проверить краевые случаи: single-форма с `login`, single-форма без `login`, мультиаккаунтная форма, недоступный connection — покрыто тестами `tests/test_hook.py`: `test_login_used_when_account_id_none`, `test_none_when_account_id_none_and_login_absent`/`_empty`, `test_account_id_takes_priority_without_reading_connection`, error-path `pytest.raises(AirflowNotFoundException)` в `_resolve_cabinet_id` и `get_calls`
- [x] запустить полный набор тестов: `pytest` — 89 passed (`airflow-provider-cian/.venv` python 3.10.20)
- [x] e2e тестов в проекте нет — пропущено (UI/Playwright отсутствуют)
- [x] проверить, что не осталось зашитого «17» применительно к **числу полей** — grep вернул единственное совпадение `CHANGELOG.md:22` (историческая запись внутри секции `## [0.2.1]`, описывает состояние 0.2.1); строка сместилась с :16 на :22 из-за новой секции 0.3.0. Других stray «17» нет

### Task 7: [Final] Финальная сверка и завершение плана
*Финальная задача — новых code-тестов нет.*
- [x] финально сверить README.md / README_RU.md / CONTEXT.md — согласованы: оба README «18 fields / 18 полей», `cabinet_id` первой строкой таблицы, «19th field / 19-е поле» для `snapshot_ts`, строка 23 про `login`/`password` обновлена; CONTEXT.md — «18-field», `cabinet_id` первым, error-policy строка `_resolve_cabinet_id` присутствует. Правок не потребовалось
- [x] `CLAUDE.md` в проекте нет — **не создавать** (никаких новых паттернов, требующих его, не вводится) — подтверждено: файл отсутствует, не создавался
- [x] переместить этот план в `docs/plans/completed/` (move deferred to orchestrator after all phases — not moved by this agent)

## Post-Completion
*Items requiring manual intervention or external systems — no checkboxes, informational only*

**Manual verification** (если применимо):
- прогнать оператор на реальном connection в обеих формах и убедиться, что `cabinet_id` заполняется ожидаемо (мультиаккаунт → `id` кабинета; single → `login`; single без `login` → null/пусто).

**External system updates** (если применимо):
- у потребителей: обновить схемы приёмников (BQ-таблицы и т.п.) — добавить колонку `cabinet_id`, учесть, что она первая; существующие CSV-парсеры, завязанные на порядок колонок, требуют пересмотра.
- версия зафиксирована планом как `0.3.0` (minor bump: additive + смена порядка/числа полей); внешнее действие — проставить git-тег и выпустить релиз.
