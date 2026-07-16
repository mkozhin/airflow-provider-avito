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
- **ВНИМАНИЕ (разворот задокументированного контракта):** сейчас README (стр. 23 EN/RU) заявляет «`login` и `password` игнорируются». Мы **осознанно** начинаем читать `conn.login` для `cabinet_id` в одиночной форме. `login` по-прежнему **не** участвует в аутентификации (учётки только из `extra`) — но перестаёт быть «полностью игнорируемым». Строка 23 в обоих README обязательно обновляется (Task 4).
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
  - Оператор пишет `cabinet_id` в JSON и в CSV (первая колонка).
  - `BQ_SCHEMA` в примере содержит 18 полей, первый — `cabinet_id`.
- **e2e tests**: в проекте нет UI/Playwright e2e — не применимо.
- Команда тестов: `pytest` (см. Task проверки).

## Progress Tracking
- отмечать выполненное `[x]` сразу
- новые задачи — с префиксом ➕
- блокеры — с префиксом ⚠️
- держать план в синхроне с фактической работой

## Solution Overview
- `cabinet_id` становится 18-м полем модели звонка и первым по порядку в `CALL_FIELDS`.
- Значение разрешается **один раз на инстанс хука** в `get_calls` (не per-record, чтобы не читать connection на каждую запись) и передаётся в `_map_record` параметром с дефолтом `None`.
- `_map_record(self, raw, cabinet_id=None)` кладёт `cabinet_id` первым ключом. Дефолт `None` сохраняет совместимость с прямым вызовом `_map_record(raw)` в тесте, который создаёт хук через `__new__`.
- Разрешение значения: helper `_resolve_cabinet_id()`:
  - `self.account_id is not None` → вернуть `self.account_id`;
  - иначе прочитать connection и вернуть `conn.login or None` (best-effort, при ошибке → `None`).
- Оператор (`operators/calls.py`) не меняется: `_CSV_FIELDS` и JSON-запись получают новое поле автоматически из `CALL_FIELDS`.

## Technical Details
- `CALL_FIELDS`: вставить `"cabinet_id"` первым элементом кортежа (перед `"id"`). Итого 18 полей.
- `_map_record`: сменить сигнатуру на `def _map_record(self, raw: dict, cabinet_id: str | None = None) -> dict:`; в возвращаемом dict `"cabinet_id": cabinet_id` — **первым** ключом, далее без изменений.
- `_resolve_cabinet_id(self) -> str | None`: приоритет `self.account_id`, затем `conn.login`, затем `None`. Обёрнут в try/except (по образцу `get_accounts`), при исключении → `None`.
- `get_calls`: в начале вычислить `cabinet_id = self._resolve_cabinet_id()`; в цикле вызывать `self._map_record(raw, cabinet_id)`.
- Значение `cabinet_id` пишется как есть (без санитайза), симметрично тому, как `account_id`/`login` заданы пользователем.
- Формат вывода: в JSON `null` при отсутствии; в CSV — пустая строка (стандартное поведение `csv.DictWriter` для `None`).
- `BQ_SCHEMA` (пример): добавить `{"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}` первым.
- CHANGELOG: новая секция версии (additive + смена порядка/числа полей → минорный бамп, `0.3.0`).

## What Goes Where
- **Implementation Steps** (`[ ]`): изменения кода, тестов, документации, примера DAG, CHANGELOG.
- **Post-Completion** (без чекбоксов): ручная проверка на реальном connection обеих форм; обновление потребляющих DAG/схем BQ у пользователя; решение о номере версии/релизе.

## Implementation Steps

### Task 1: Добавить `cabinet_id` в `CALL_FIELDS` и `_map_record`, разрешение значения в хуке

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_operator.py`
- Modify: `tests/test_hook.py`

- [ ] в `CALL_FIELDS` добавить `"cabinet_id"` первым элементом (перед `"id"`); обновить комментарий над `CALL_FIELDS` (`avito.py:18-22`), где упоминается модель записи
- [ ] изменить сигнатуру `_map_record` на `(self, raw, cabinet_id: str | None = None)` и добавить `"cabinet_id": cabinet_id` первым ключом возвращаемого dict; обновить docstring `_map_record` (`avito.py:328`) «17-field» → «18-field»
- [ ] добавить метод `_resolve_cabinet_id(self) -> str | None`: `self.account_id` → иначе `conn.login or None` → при исключении `None` (try/except, best-effort)
- [ ] в `get_calls` вычислить `cabinet_id = self._resolve_cabinet_id()` до цикла и передавать его в `self._map_record(raw, cabinet_id)`
- [ ] обновить `test_csv_fields_match_mapped_record` (`tests/test_operator.py`): убедиться, что `tuple(record.keys()) == CALL_FIELDS` c `cabinet_id` первым; добавить кейс `_map_record(raw, "acc1")` → `record["cabinet_id"] == "acc1"`
- [ ] **обновить существующий `test_full_record_17_fields` (`tests/test_hook.py:248`)**: переименовать в `test_full_record_18_fields`, сменить `assert len(record) == 17` → `== 18`, добавить проверку `record["cabinet_id"]` (для `_make_hook()` без `account_id` → `None`, т.к. в extra нет `login`)
- [ ] добавить в `tests/test_hook.py` тесты `_resolve_cabinet_id`: `account_id` задан → его значение; `account_id=None` + `login` в connection → `login`; `account_id=None` + пустой/отсутствующий `login` → `None`
- [ ] добавить тест, что `CALL_FIELDS[0] == "cabinet_id"` и `len(CALL_FIELDS) == 18`
- [ ] запустить тесты — должны пройти до следующей задачи

### Task 2: Проверить сквозную запись `cabinet_id` в JSON и CSV оператором

**Files:**
- Modify: `tests/test_operator.py`

- [ ] проверить, что `operators/calls.py` не требует правок (колонка `cabinet_id` приходит из `_CSV_FIELDS = list(CALL_FIELDS)`)
- [ ] добавить/расширить тест JSON-вывода: запись содержит `cabinet_id` (первым) с ожидаемым значением при заданном `account_id`
- [ ] добавить/расширить тест CSV-вывода: заголовок начинается с `cabinet_id`, значение попадает в первую колонку; при `None` — пустая строка
- [ ] проверить, что при `add_snapshot_ts=True` `snapshot_ts` по-прежнему добавляется в конец JSON, а `cabinet_id` остаётся первым
- [ ] запустить тесты — должны пройти до следующей задачи

### Task 3: Обновить пример DAG (`BQ_SCHEMA`) и его тест

**Files:**
- Modify: `examples/bq_and_s3_multi_account_dag.py`
- Modify: `tests/test_example_dag_multi_account.py`

- [ ] добавить в `BQ_SCHEMA` поле `{"name": "cabinet_id", "type": "STRING", "mode": "NULLABLE"}` первым элементом
- [ ] обновить комментарий «17 fields» → «18 fields» в `examples/bq_and_s3_multi_account_dag.py`
- [ ] переименовать/обновить `test_bq_schema_has_17_fields` → проверка на 18 полей и что первое поле — `cabinet_id`
- [ ] запустить тесты — должны пройти до следующей задачи

### Task 4: Обновить документацию и CHANGELOG

**Files:**
- Modify: `README.md`
- Modify: `README_RU.md`
- Modify: `CONTEXT.md`
- Modify: `CHANGELOG.md`

- [ ] `README.md:89`: «17 fields» → «18 fields»
- [ ] `README.md:91-107`: вставить строку `| \`cabinet_id\` | str | Avito cabinet id (`account_id`, else connection `login`, else null) |` **первой** в таблице полей (перед `id`)
- [ ] `README.md:111`: «an 18th field is added» (`snapshot_ts`) → «a 19th field is added»
- [ ] `README.md:23`: обновить «Only the **Extra** field is used. `login` and `password` are ignored.» — уточнить, что `login` для аутентификации не используется, но читается как `cabinet_id` в одиночной форме; `password` по-прежнему игнорируется
- [ ] `README_RU.md:89`: «17 полей» → «18 полей»; строка 91-107: добавить `cabinet_id` первой строкой таблицы; строка 111: «18-е поле» → «19-е поле»; строка 23: аналогично EN обновить формулировку про `login`
- [ ] `CONTEXT.md`: обновить упоминания «17» → «18» (строки про `Call` и `CALL_FIELDS`), добавить `cabinet_id` в описание модели
- [ ] `CHANGELOG.md`: добавить секцию `## [0.3.0] - Unreleased` с записью в `### Added` про `cabinet_id` (поле добавлено первым; изменение порядка/числа полей — учесть потребителям схем; в single-форме теперь читается `conn.login`). **Не трогать** историческую строку `CHANGELOG.md:16` про «17 полей» (описывает состояние 0.2.1)
- [ ] тесты кода не затрагиваются; убедиться, что нет автотестов, проверяющих текст README/CHANGELOG (grep) — при наличии обновить

### Task 5: Verify acceptance criteria
- [ ] проверить, что все требования из Overview реализованы (JSON+CSV, `cabinet_id` первым, приоритет `account_id`→`login`→null)
- [ ] проверить краевые случаи: single-форма с `login`, single-форма без `login`, мультиаккаунтная форма
- [ ] запустить полный набор тестов: `pytest`
- [ ] e2e тестов в проекте нет — пропустить
- [ ] проверить, что нигде не осталось зашитого «17» применительно к числу полей (`grep -rn "17" --include=*.py --include=*.md`). **Ложные срабатывания игнорировать**: `CHANGELOG.md:16` (историческая запись 0.2.1) остаётся «17»; прочие числовые «17» вне контекста числа полей не трогать

### Task 6: [Final] Обновить документацию проекта и завершить план
- [ ] финально сверить README.md / README_RU.md / CONTEXT.md
- [ ] обновить CLAUDE.md, если появились новые паттерны (вероятно, не требуется)
- [ ] переместить этот план в `docs/plans/completed/`

## Post-Completion
*Items requiring manual intervention or external systems — no checkboxes, informational only*

**Manual verification** (если применимо):
- прогнать оператор на реальном connection в обеих формах и убедиться, что `cabinet_id` заполняется ожидаемо (мультиаккаунт → `id` кабинета; single → `login`; single без `login` → null/пусто).

**External system updates** (если применимо):
- у потребителей: обновить схемы приёмников (BQ-таблицы и т.п.) — добавить колонку `cabinet_id`, учесть, что она первая; существующие CSV-парсеры, завязанные на порядок колонок, требуют пересмотра.
- принять решение о номере версии и релизе (предложено `0.3.0`).
