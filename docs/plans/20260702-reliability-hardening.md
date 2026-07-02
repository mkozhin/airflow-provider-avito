# Reliability Hardening — доработки надёжности по итогам аудита 2026-07-02

## Overview

Точечные исправления надёжности в `AvitoHook` и `AvitoCallsOperator` по итогам
архитектурного аудита:

1. **Пагинация `get_calls`**: неполная страница (`len(calls) < limit`) — гарантированно
   последняя, но текущий цикл всё равно делает ещё один запрос за пустой страницей —
   сразу после предыдущего, без 62-секундной паузы. На эндпоинте с квотой 1 req/min
   это почти гарантированный 429. Исправление: завершать цикл на неполной странице.
2. **429 в `_make_request`**: текущий backoff 1–2–4 с (суммарно 7 с) бессмыслен при
   квоте 1 req/min — ретраи почти наверняка снова получат 429. Исправление: для 429
   ждать по заголовку `Retry-After` (если числовой), иначе ~61 с; для 5xx оставить
   короткий backoff `_BACKOFF_DELAYS` без изменений.
3. **`add_snapshot_ts=True` + `output_format="csv"`**: сейчас комбинация молча
   игнорируется (snapshot_ts не попадает в CSV без какого-либо сигнала). Исправление:
   явный `ValueError` в `__init__` оператора.
4. **Не-JSON ответы**: `resp.json()` в `_fetch_token` и `_make_request` без обработки —
   HTML от прокси/балансировщика с кодом 200 уронит таску сырым `JSONDecodeError`.
   Исправление: перехват и `AirflowException` с фрагментом тела ответа.
5. **README (EN + RU)**: задокументировать два осознанных решения — хранение файлов
   на локальном диске воркера (downstream-таски должны выполняться на том же воркере)
   и таймзону `+03:00` (API отдаёт время в МСК без указания зоны, провайдер добавляет
   её явно).

**Вне скоупа** (осознанные решения владельца, не трогать): CI-workflow для тестов,
`test_connection`/кнопка Test, конфигурируемый endpoint, снятие pin `apache-airflow<3.0`,
параметризация `time.sleep(62)`, deferrable operator.

## Context (from discovery)

- Файлы: `airflow_provider_avito/hooks/avito.py` (448 строк; `_make_request` строки
  265–310, `get_calls` строки 391–436), `airflow_provider_avito/operators/calls.py`
  (96 строк; `__init__` строки 30–51, `execute` строки 72–96), `tests/test_hook.py`,
  `tests/test_operator.py`, `README.md`, `README_RU.md`, `CHANGELOG.md`, `CONTEXT.md`.
- Паттерны: политики ошибок задокументированы в `CONTEXT.md` («Error policies»);
  `_mock_response` в `tests/test_hook.py` — MagicMock без атрибута `headers`
  (реальный dict), при чтении `resp.headers.get(...)` вернёт MagicMock — хелпер
  нужно дополнить.
- Существующие тесты, которые заденут правки: в `TestGetCalls` у большинства тестов
  после фикса пагинации лишние элементы `side_effect` просто не используются
  (`test_single_page`, `test_nested_result_format`, `test_filters_calls_outside_range`,
  `test_multi_day_range`, `test_pagination_two_pages`), **но**
  `test_page_without_start_time_does_not_trigger_early_stop` СЛОМАЕТСЯ: его page1
  содержит 2 записи (неполная страница) — новое правило завершит цикл до page2 с
  единственной in-range записью, `result` станет `[]` вместо 1 записи. Тест нужно
  переписать (page1 — полная страница из 1000 записей без `startTime`), сохранив
  покрытие vacuous-`all([])` guard. Также: `test_pagination_two_pages` стоит усилить
  проверкой числа запросов (мок нужно связать с переменной — `as mock_req`),
  `test_retries_on_429`, `test_sleep_backoff_delays` — совместимы,
  `test_snapshot_ts_not_added_to_csv` тестирует молчаливое игнорирование —
  заменить на проверку `ValueError`.
- READMEs синхронизированы (EN и RU) — правки вносить в оба.

## Development Approach

- **testing approach**: Regular (код, затем тесты в рамках той же задачи)
- complete each task fully before moving to the next
- make small, focused changes
- **CRITICAL: every task MUST include new/updated tests** for code changes in that task
  - tests are not optional - they are a required part of the checklist
  - tests cover both success and error scenarios
- **CRITICAL: all tests must pass before starting next task** - no exceptions
- **CRITICAL: update this plan file when scope changes during implementation**
- run tests after each change: `python -m pytest tests/ -q`
- maintain backward compatibility (кроме задокументированного изменения:
  `add_snapshot_ts=True` + CSV теперь ошибка вместо молчаливого игнорирования)

## Testing Strategy

- **unit tests**: pytest, обязательны в каждой задаче; моки через `unittest.mock`
  (`patch("requests.post")`, `patch.object(hook, "_make_request")`) — как в
  существующей базе. `time.sleep` всегда мокается.
- **e2e tests**: в проекте отсутствуют — не применимо.

## Progress Tracking

- mark completed items with `[x]` immediately when done
- add newly discovered tasks with ➕ prefix
- document issues/blockers with ⚠️ prefix
- update plan if implementation deviates from original scope

## Solution Overview

Все правки локальны и не меняют внешние интерфейсы (кроме новой валидации в
`AvitoCallsOperator.__init__`). Швы из `CONTEXT.md` сохраняются: auth-lifecycle
остаётся в `_request_calls_page`, retry-политика — внутри `_make_request`,
`get_calls` — чистая пагинация.

Ключевые решения:

- **Правило завершения пагинации**: «неполная страница — последняя». Пустая страница
  остаётся терминальной для случая, когда предыдущая была ровно полной. Early-stop
  по `date_to` не меняется.
- **Разделение retry-задержек по классу ошибки**: 429 — «квотная» ошибка, ждать до
  следующего окна (Retry-After или `_RATE_LIMIT_DELAY = 61`); 5xx — транзиентная,
  короткий exponential backoff. Количество попыток общее и не меняется
  (`len(_BACKOFF_DELAYS) + 1 = 4`).
- **`Retry-After` — политика bounded wait (осознанно, не «слепое» следование
  заголовку)**: учитывается только числовая форма (секунды); HTTP-date и мусор —
  fallback на 61 с; значение клампится в [1, 300] с. Обоснование cap: заголовок —
  значение, контролируемое сервером; без ограничения аномальный `Retry-After`
  (например, 86400) повесил бы слот воркера на сутки. При квоте 1 req/min реальный
  `Retry-After` ≤ 60 с; если сервер действительно требует > 300 с — попытки
  исчерпаются, таска упадёт, и сработают retry уровня Airflow (в примере DAG:
  `retries=2`, `retry_delay=5min`). Это компромисс «ранний ретрай vs зависший слот»
  в пользу предсказуемого времени выполнения. Формулировки в CHANGELOG/CONTEXT.md
  должны описывать именно bounded wait, а не безусловное следование заголовку.
- **JSON-guard**: `requests.exceptions.JSONDecodeError` наследует `ValueError` —
  ловим `ValueError`, поднимаем `AirflowException` с `resp.text[:200]`, как в
  остальных сообщениях об ошибках хука.

## Technical Details

### `hooks/avito.py`

Новая константа и хелпер (модульный уровень, рядом с `_BACKOFF_DELAYS`):

Все новые комментарии и docstrings в коде — **на английском**, как в остальной
кодовой базе (русский — только в плане и пользовательской документации):

```python
#: Delay before retrying a 429: the callsByTime quota is 1 req/min, so the
#: short 5xx backoff would land inside the same rate-limit window.
_RATE_LIMIT_DELAY = 61
#: Upper bound for a server-supplied Retry-After (bounded wait): an anomalous
#: header must not park the worker slot for hours.
_RETRY_AFTER_CAP = 300


def _retry_delay(resp: requests.Response, attempt: int) -> float:
    """Delay before retrying *resp*: 429 → Retry-After clamped to [1, cap],
    else _RATE_LIMIT_DELAY; non-429 → _BACKOFF_DELAYS[attempt]."""
    if resp.status_code != 429:
        return _BACKOFF_DELAYS[attempt]
    retry_after = resp.headers.get("Retry-After")
    if retry_after is not None:
        try:
            return min(max(float(retry_after), 1.0), _RETRY_AFTER_CAP)
        except (TypeError, ValueError):
            pass
    return _RATE_LIMIT_DELAY
```

В retry-ветке `_make_request` — задержка через хелпер + WARNING в лог:

```python
if resp.status_code in _RETRY_STATUSES:
    if attempt < len(_BACKOFF_DELAYS):
        delay = _retry_delay(resp, attempt)
        log.warning(
            "Avito API returned %s, retrying in %s s (attempt %d/%d)",
            resp.status_code, delay, attempt + 1, len(_BACKOFF_DELAYS),
        )
        time.sleep(delay)
        continue
    raise AirflowException(...)  # без изменений
```

JSON-guard (оба места):

```python
try:
    data = resp.json()
except ValueError as e:
    raise AirflowException(
        f"Avito ... returned HTTP-200 with a non-JSON body: {resp.text[:200]}"
    ) from e
```

Завершение пагинации в `get_calls` (вместо условного sleep в конце цикла):

```python
# A partial page is the last one — do not issue an extra request
# for the empty page that would follow.
if len(calls) < limit:
    break
offset += limit
time.sleep(62)
```

Обновить docstring `get_calls` (условие паузы и завершения).

### `operators/calls.py`

В `__init__` после проверки `output_format`:

```python
if add_snapshot_ts and output_format != "json":
    raise ValueError(
        f"add_snapshot_ts=True is only supported with output_format='json', "
        f"got {output_format!r}"
    )
```

В `execute` условие `if snapshot_ts and self.output_format == "json":` упрощается до
`if snapshot_ts:` (инвариант гарантирован конструктором).

### `tests/test_hook.py`

`_mock_response` дополняется параметром `headers` (реальный dict, по умолчанию `{}`),
чтобы `resp.headers.get("Retry-After")` возвращал `None`, а не MagicMock.

### Документация

- `README.md` / `README_RU.md`: секция-примечание про локальный диск (файлы пишутся
  в `base_dir` на воркере, пути передаются через XCom — downstream-таски, читающие
  файлы, должны выполняться на том же воркере; очистку делает DAG, см. пример) и
  про таймзону (`date_from` интерпретируется как `T00:00:00+03:00`: API Avito отдаёт
  время в МСК без указания зоны, провайдер фиксирует её явно; границы диапазона дат —
  по МСК). Плюс упоминание retry-поведения 429 в описании хука, если там есть
  подходящая секция.
- `CHANGELOG.md`: новая секция (Unreleased/следующая версия) с четырьмя пунктами.
- `CONTEXT.md`: обновить «Error policies» (429 → Retry-After/61 с, cap 300 с;
  не-JSON тело → AirflowException) и описание пагинации `get_calls` (правило
  «неполная страница — последняя»); зафиксировать инвариант оператора
  (`add_snapshot_ts` ⇒ `output_format="json"`).

## What Goes Where

- **Implementation Steps**: правки кода, тестов и документации в этом репозитории.
- **Post-Completion**: проверка на живом Airflow-стенде (реальный 429 не
  воспроизводится юнит-тестами), публикация релиза.

## Implementation Steps

### Task 1: Завершение пагинации get_calls на неполной странице

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] в `get_calls` заменить хвост цикла: `if len(calls) < limit: break`, затем
      `offset += limit; time.sleep(62)` — лишний запрос за пустой страницей исчезает
- [ ] обновить docstring `get_calls`: пауза 62 с — только между полными страницами;
      неполная страница завершает цикл без дополнительного запроса
- [ ] переписать `test_page_without_start_time_does_not_trigger_early_stop`
      (tests/test_hook.py:402–419): page1 — **полная** страница (1000 записей без
      `startTime`), page2 — in-range запись; иначе тест сломается при новом правиле
      «неполная страница — последняя», а покрытие vacuous-`all([])` guard должно
      сохраниться
- [ ] добавить тест: неполная первая страница → ровно один вызов `_make_request`,
      `time.sleep` не вызывался
- [ ] добавить тест терминального поведения на ровно полной последней странице:
      1000 in-range записей + пустая page2 → ровно два вызова `_make_request`,
      ровно один `time.sleep(62)`
- [ ] усилить `test_pagination_two_pages`: полная страница (1000) + неполная (1) →
      ровно два запроса (без третьего за пустой страницей), sleep один раз;
      связать мок с переменной (`patch.object(..., side_effect=...) as mock_req`)
      для проверки `call_count`
- [ ] проверить, что остальные тесты `TestGetCalls` проходят (их лишние элементы
      `side_effect` просто не используются)
- [ ] run tests — must pass before task 2: `python -m pytest tests/ -q`

### Task 2: Retry-After / 61 с для 429 в _make_request

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] добавить константы `_RATE_LIMIT_DELAY = 61`, `_RETRY_AFTER_CAP = 300` и
      модульный хелпер `_retry_delay(resp, attempt)` (см. Technical Details)
- [ ] в retry-ветке `_make_request` брать задержку из `_retry_delay` и логировать
      WARNING со статусом, задержкой и номером попытки
- [ ] дополнить `_mock_response` в `tests/test_hook.py` параметром `headers`
      (реальный dict, по умолчанию `{}`)
- [ ] тесты `_retry_delay`/ретраев: 429 без Retry-After → sleep 61; 429 с
      `Retry-After: "30"` → sleep 30.0; `Retry-After: "9999"` → cap 300;
      `Retry-After: "garbage"` → fallback 61; 503 → задержки `_BACKOFF_DELAYS`
      как раньше (`test_sleep_backoff_delays` не меняется)
- [ ] тест: исчерпание ретраев на 429 по-прежнему поднимает `AirflowException`
- [ ] run tests — must pass before task 3: `python -m pytest tests/ -q`

### Task 3: ValueError для add_snapshot_ts + CSV в операторе

**Files:**
- Modify: `airflow_provider_avito/operators/calls.py`
- Modify: `tests/test_operator.py`

- [ ] в `AvitoCallsOperator.__init__` поднимать `ValueError` при
      `add_snapshot_ts=True` и `output_format != "json"`
- [ ] упростить условие в `execute`: `if snapshot_ts:` (проверка формата больше
      не нужна — инвариант конструктора)
- [ ] заменить `test_snapshot_ts_not_added_to_csv` на
      `test_snapshot_ts_with_csv_raises`: конструктор с `output_format="csv",
      add_snapshot_ts=True` → `pytest.raises(ValueError, match="add_snapshot_ts")`
- [ ] проверить, что остальные snapshot_ts-тесты (json, default, empty) проходят
      без изменений
- [ ] run tests — must pass before task 4: `python -m pytest tests/ -q`

### Task 4: JSON-guard в _fetch_token и _make_request

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] обернуть `resp.json()` в `_fetch_token`: `ValueError` →
      `AirflowException("Avito token response is not valid JSON: ...")` с
      `resp.text[:200]` и `from e`
- [ ] обернуть `resp.json()` в 200-ветке `_make_request`: `ValueError` →
      `AirflowException("Avito API returned HTTP-200 with a non-JSON body: ...")`
- [ ] тест `_fetch_token`: `resp.json` кидает `ValueError` (side_effect), явно задать
      `resp.text = "<html>Bad Gateway</html>"` → `AirflowException` с match по
      "not valid JSON" и проверкой, что фрагмент тела попал в сообщение
- [ ] тест `_make_request`: HTTP-200 c не-JSON телом (`resp.text = "<html>..."`) →
      `AirflowException` с match по "non-JSON" и фрагментом тела в сообщении
- [ ] run tests — must pass before task 5: `python -m pytest tests/ -q`

### Task 5: Документация — README (EN+RU), CHANGELOG, CONTEXT.md

**Files:**
- Modify: `README.md`
- Modify: `README_RU.md`
- Modify: `CHANGELOG.md`
- Modify: `CONTEXT.md`

- [ ] README.md + README_RU.md: примечание про локальный диск (задуманное
      поведение: файлы в `base_dir` воркера, пути через XCom, downstream — на том
      же воркере) — синхронно в обоих файлах
- [ ] README.md + README_RU.md: примечание про таймзону МСК (`+03:00` добавляется
      провайдером, т.к. API отдаёт время в МСК без зоны; границы дат — по МСК)
- [ ] README.md + README_RU.md: упомянуть новое retry-поведение 429 (Retry-After /
      ~61 с) и ошибку на `add_snapshot_ts` + CSV, если эти параметры описаны
- [ ] CHANGELOG.md: секция `## [Unreleased]` (переименовать в версию при релизе,
      в стиле существующих `## [X.Y.Z] - дата`) — 4 пункта (пагинация,
      429 bounded wait, ValueError, JSON-guard) + примечания в README; отметить
      также новый WARNING-лог при ретраях (теперь пишется и для 5xx, раньше
      ретраи были молчаливыми)
- [ ] CONTEXT.md: обновить «Error policies» (429, не-JSON) и правило завершения
      пагинации; зафиксировать инвариант `add_snapshot_ts` ⇒ json
- [ ] run tests — must pass before task 6: `python -m pytest tests/ -q`

### Task 6: [Final] Verify acceptance criteria and finalize

- [ ] verify all requirements from Overview are implemented (пп. 1–5)
- [ ] verify edge cases are handled: ровно полная страница; пустая первая страница;
      Retry-After нечисловой/огромный; `add_snapshot_ts=False` + CSV (валидно)
- [ ] финальная сверка README/CHANGELOG/CONTEXT с фактическими правками;
      убедиться, что EN и RU README синхронны по содержанию новых примечаний
- [ ] run full test suite — must pass: `python -m pytest tests/ -q`
- [ ] move this plan to `docs/plans/completed/`

## Post-Completion

*Items requiring manual intervention or external systems - no checkboxes, informational only*

**Manual verification**:
- прогон на живом Airflow-стенде с реальным подключением: многостраничная выгрузка
  (>1000 звонков) — убедиться, что 429 не возникает и лишнего запроса нет;
  поведение при реальном 429 (лог WARNING, ожидание, успешный ретрай)

**External system updates**:
- публикация нового релиза на PyPI по тегу (workflow `publish.yml`) после проверки
