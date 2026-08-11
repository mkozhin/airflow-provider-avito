# Диагностическое логирование сырых request/response callsByTime в Loki

> **Ревизия 4.** См. секцию "История ревью" в конце файла — коротко: ревизия 1
> была написана на устаревшем чекауте с архитектурными проблемами (внутренний
> ревью + независимый `codex exec`); ревизия 2 переехала на актуальный код и
> переработала дизайн; ревизия 3 содержала конкретные баги control-flow
> (внутренний ревью); эта ревизия (4) исправляет находки повторного
> независимого `codex exec`-ревью ревизии 3 — главная из них: план сам себе
> противоречил в том, что происходит при аномальной форме ответа (Overview
> обещал `AirflowException`, псевдокод для части случаев тихо возвращал успех
> с частичными данными).

## Overview

`AvitoHook` сейчас не сохраняет нигде сырой HTTP-обмен с Avito CPA API —
только финальную сводку `"Collected N calls for DATE_FROM — DATE_TO"` в конце
`get_calls`. Это не позволяет разобраться постфактум, что именно ответил
Avito в конкретном прогоне (пример инцидента: одинаковый запрос вернул 0
звонков в 05:50 UTC и 78 звонков в 08:52 UTC того же дня, оба раза HTTP 200
без ошибки — разобраться, что было в сыром ответе первого прогона, оказалось
невозможно).

Задача: на каждую попытку HTTP-запроса к `callsByTime` (включая ретраи и
обновление токена на 401) эмитить ровно одно компактное диагностическое
событие — исход попытки, тайминг, параметры запроса, HTTP-статус, количество
записей в сырой странице — во внешний лог-агрегатор Loki. **Не** в логи
Airflow (непредсказуемый retention, не то место, которое нужно мониторить), и
**без** самих данных о звонках.

Фича полностью аддитивная и по умолчанию выключена (`loki_conn_id=None` на
операторе) — поведение существующих DAG'ов не меняется, пока кто-то явно не
сконфигурирует Loki-connection.

**Единственное намеренное изменение наблюдаемого поведения** (без диагностики
тоже, независимо от того, включён Loki или нет): HTTP-200 с нераспознаваемым
телом — невалидный JSON, JSON не-объект, отсутствующий/не-списком `calls`,
или список `calls`, где хотя бы один элемент не объект — **всегда** даёт
`AirflowException` с понятным текстом вместо либо сырого Python-исключения
(`JSONDecodeError`/`AttributeError`), либо (что было бы хуже) тихого
завершения с частичными данными. Это единая политика без исключений — см.
`_extract_calls`/`_make_request` в Solution Overview.

## Context (from discovery)

- **Репозиторий актуализирован** (`git pull --ff-only origin main`).
  Актуальный `HEAD` включает переименование `cabinet_id` → `account_id`
  (CHANGELOG 0.3.0/0.3.1) — повлияло на дизайн (см. ниже).
- **Файлы:**
  - `airflow_provider_avito/hooks/avito.py`:
    - `AvitoHook._make_request(token, offset, datetime_from)` (строка ~270) —
      единственное место, которое видит сырой `requests.Response` до
      какой-либо обработки. Здесь будет эмиссия события.
    - `AvitoHook._resolve_account_id()` (строка ~342) — возвращает
      бизнес-`account_id` кабинета: `self.account_id` в multi-форме, либо
      `conn.login or None` в single-форме (требует чтения коннекшена;
      ошибка чтения **пробрасывается**, не глушится). Не то же самое, что
      `self.account_id` (в single-форме всегда `None`). `get_calls` резолвит
      его один раз и передаёт в `_map_record`. Диагностические события
      используют именно этот резолвленный account_id.
    - `get_calls` (строка ~429) содержит инлайновую распаковку
      `payload = data.get("result", data); calls = payload.get("calls") or []`
      — единственный сейчас источник знания о двойном формате ответа Avito.
      Выносится в переиспользуемый хелпер `_extract_calls`.
    - Конвенция кэширования "резолвлено один раз за жизнь хука" уже есть:
      `_ensure_credentials()` (строка ~332) кэширует `self._credentials`,
      `_get_token`/`self._token` кэширует OAuth-токен. account_id для
      диагностики кэшируется тем же способом (не параметром через
      `_make_request`/`_request_calls_page`).
    - `CALL_FIELDS` — 18 полей (`account_id` первым).
  - `airflow_provider_avito/operators/calls.py` — `AvitoCallsOperator.execute()`
    создаёт `AvitoHook(avito_conn_id=..., account_id=...)`; сюда добавится
    конструирование `LokiClient`. `BaseOperator` даёт `self.task_id` и
    property `self.dag_id` (безопасно без привязки к DAG, возвращает
    `f"adhoc_{self.owner}"`). `context["ti"].try_number`/`.map_index` дают
    номер попытки таски и индекс маппинга (`-1`, если не mapped).
  - `tests/test_hook.py`:
    - `_make_hook(extra=None, login=None)` / `_make_hook_with_token()` —
      хелперы; `hook.get_connection = MagicMock(...)` (метод экземпляра).
    - `_mock_response(status_code, json_data=None)` (строка ~43) — **не
      поддерживает `headers`** — расширяется в Task 4.
    - `TestMakeRequestRetry` (строка ~162) патчит глобальный `requests.post`
      (`side_effect=[...]`). Push в Loki мокается отдельно (`LokiClient.push`).
    - `TestRequestCallsPage` (строка ~591) мокает `hook._make_request`
      **целиком** — эти тесты не проходят через новую инструментацию внутри
      `_make_request` и не заменяют композитные HTTP-уровневые тесты,
      которых требует Task 4 (см. ниже).
    - `test_account_id_is_required_argument` (строка ~283-288): у
      `_map_record` намеренно нет default для `account_id` — довод в пользу
      инстанс-кэша вместо параметра-с-default и для диагностического
      account_id.
  - `tests/test_operator.py` — 22 теста, хелперы `_make_operator()` /
    `_make_context()` / `_make_record()`. `test_operator_passes_account_id_to_hook`
    (строка ~263-270) — строгая проверка `assert_called_once_with(...)`,
    новый kwarg ломает тест, если его не обновить явно. `_make_context()`
    возвращает `{"run_id": ..., "dag_run": ...}` — ключей `dag`/`task`/`ti`
    там нет.
  - `CONTEXT.md` — таблицы "Key seams"/"Error policies"; там же явно
    написано, что не все внешние интеграции в проекте best-effort —
    `_get_credentials`/`_request_calls_page`/`_resolve_account_id` падают
    жёстко нарочно. Best-effort — точечный выбор для диагностики.
  - `CHANGELOG.md`, `README.md`, `README_RU.md` — синхронно документируются.
    Последний тег — `v0.3.1`; новая фича обычно уходит минорной версией
    (`0.4.0`) — **перепроверить `git tag --sort=-creatordate | head -1` на
    момент реализации**.
- **Зависимости:** `requests>=2.28` уже объявлена, новых не требуется.
- **Целевая инфраструктура Loki** (см. Post-Completion) — Grafana Cloud /
  внутренний Loki на `mgcom.ru`, ожидается single-tenant или auth-gateway,
  проставляющий tenant identity самостоятельно. Multi-tenant `X-Scope-OrgID`
  **не поддерживается** этой версией — см. "Что не делаем".

## Проверено по официальной OpenAPI-схеме Avito (`/cpa/v2/callsByTime`)

- Тело запроса: только `dateTimeFrom` (обязательно), `limit` (обязательно),
  `offset` (опционально) — `dateTimeTo` в API не существует.
- Ответ по документации: `{"calls": [...], "error": {...}}` без обёртки
  `result`; по факту API реально оборачивает в `{"result": {"calls": [...]}}`
  (см. CHANGELOG 0.1.2) — код уже обрабатывает оба варианта.
- В ответе нет `total`/курсора пагинации.
- HTTP-заголовки задокументированы только для 429
  (`X-RateLimit-Limit`/`X-RateLimit-Remaining`) — план собирает именно их на
  429-ветке, длина каждого значения ограничена (см. Solution Overview).
- Пустой `calls: []` без `error` — валидный по контракту ответ "звонков нет".
- `CpaError` = `{"code": int, "message": str}` — allowlist для полей события.

## Development Approach

- **Testing approach:** Regular (код сначала, потом тесты).
- Каждая задача — маленький логический шаг, тесты обязательны в конце,
  следующая задача не начинается с падающими тестами.
- Обратная совместимость: `loki_conn_id=None` / `loki=None` по умолчанию.
  Сигнатуры `_make_request`/`_request_calls_page` не меняются вообще —
  account_id читается из инстанс-кэша хука.

## Testing Strategy

- **Unit-тесты**: новый `tests/test_loki.py`, `tests/test_hook.py`,
  существующий `tests/test_operator.py` (дополняется).
- `requests.post` мокается для Avito-запросов как и раньше; push в Loki
  мокается отдельно, через `LokiClient.push`.
- Для сценариев 401-рефреша и исчерпания ретраев (Task 4) тесты идут через
  **реальный HTTP-уровень** (`requests.post` с несколькими откликами через
  `side_effect`), а не через мок `_make_request` целиком — иначе новая
  инструментация (сборка события, вызов `push`) не проверяется вовсе.
- E2E-тестов в проекте нет (нет UI) — не применимо.

## Solution Overview

### Инъекция диагностики одним объектом

`AvitoHook.__init__` получает **один** новый опциональный параметр:
`loki: LokiClient | None = None`. `LokiClient` (новый класс, `hooks/loki.py`)
инкапсулирует: resolved connection (лениво, кэш на экземпляре), контекст
корреляции (`dag_id`/`task_id`/`dag_run_id`/`try_number`/`map_index`,
переданы один раз при конструировании из `AvitoCallsOperator.execute()`),
labels, circuit-breaker. `AvitoHook`/`_make_request` не знают про Airflow-
контекст и про Loki-специфику — вызывают `self._loki.push(event_dict)`, если
`self._loki is not None`.

**Модель конкурентности:** `LokiClient` не потокобезопасен — как и остальное
состояние `AvitoHook` (`self._token`, `self._credentials`). Один оператор
создаёт один `LokiClient` на один вызов `execute()`; все страницы пагинации
и обе стороны 401-рефреша идут через один и тот же экземпляр
последовательно, в одном потоке (стандартная модель выполнения Airflow-таски
— конкурентного доступа к одному хуку в этой кодовой базе нигде нет).

### `LokiClient` (в `hooks/loki.py`)

**Wire-формат** (Loki push API, `POST {url}`, `Content-Type: application/json`):

```python
def push(self, event: dict) -> None:
    try:
        conn = self._resolve()  # cached; None if unresolved/disabled
        if conn is None:
            return
        url, auth, is_https = self._target  # cached alongside conn
        if auth is not None and not is_https:
            self._fail_once("refusing to send Basic Auth credentials over a non-HTTPS URL")
            return

        body = {**self._context, **event}  # event wins on key collision; key-sets are
                                            # disjoint by contract (context: dag_id/task_id/
                                            # dag_run_id/try_number/map_index; event: everything
                                            # _make_request computes) — collision is defensive,
                                            # should never trigger in practice
        payload = {
            "streams": [
                {
                    "stream": {"service": _SERVICE},  # only label
                    "values": [[str(time.time_ns()), json.dumps(body, ensure_ascii=False, default=str)]],
                }
            ]
        }
        resp = requests.post(url, json=payload, auth=auth, timeout=(2, 3), allow_redirects=False)
        if resp.status_code != 204:
            raise ValueError(f"Loki push returned {resp.status_code} (expected 204)")
    except Exception:
        self._fail_once("push failed", exc_info=True)
```

- **Timestamp записи в Loki = момент вызова `push()`** (`time.time_ns()`),
  **не** `sent_at` из тела события — избегает риска, что задержанная
  доставка будет отклонена Loki как "слишком старая" запись (хотя дефолтный
  `reject_old_samples_max_age` у Loki — 7 дней, а тут задержка максимум в
  секундах; выбор timestamp'а push-момента остаётся оправданным как более
  простой и однозначный источник, а не как защита от реальной угрозы).
  `default=str` в `json.dumps` — защитный барьер на случай несериализуемого
  значения (доп. к catch-all).
- **Merge контекста и события: `{**self._context, **event}`, событие
  побеждает при коллизии ключей** (коллизий по контракту не должно быть —
  наборы ключей не пересекаются; тест на явную коллизию — см. Task 1).
- **Labels: только `service="airflow-provider-avito"`** (модульная
  константа `_SERVICE`). Всё остальное — в тело.
- **`push(event: dict) -> None` не бросает исключений НИ ПРИ КАКИХ
  обстоятельствах** — вся операция обёрнута в один `try/except Exception`.
  Критично: `_make_request` вызывает `push` из `finally` (см. ниже), и
  исключение внутри `finally` заменяет исходное — если `push` когда-либо
  бросит, это может тихо подменить `AirflowException`/`_AvitoAuthError` на
  ошибку диагностики.
- **Connection и target (URL/auth/is_https) резолвятся через
  `BaseHook.get_connection(conn_id)`** (module-level style, как в
  `get_accounts`), лениво при первом `push`, кэшируются на экземпляре.
- **Circuit breaker: `_fail_once(...)` логирует WARNING только на первый
  вызов** за жизнь экземпляра (флаг `self._disabled=True` выставляется сразу
  же и разрешает push пропускать все дальнейшие HTTP-попытки немедленно —
  включая ветку "resolve не удался"). Формулировка acceptance-критерия:
  **"push вызывается на каждую попытку HTTP-запроса, пока клиент не
  отключился circuit breaker'ом"**, не безусловно на каждую попытку — после
  первого сбоя дальнейшие вызовы `push()` являются no-op намеренно. Без
  этого сбойная Loki добавляла бы до ~8 попыток на страницу (4 ретрая × до
  2 вызовов `_make_request` на 401-рефреш) по 5с таймаута каждая.
- **HTTPS обязателен, если задан login/password.** Если итоговый URL не
  `https://` (сравнение через `urllib.parse.urlsplit(url).scheme.lower()`,
  не через `str.startswith` — регистронезависимо и корректно для host,
  переданного уже с явной схемой), а `login` при этом задан — push
  пропускается целиком с одним WARNING.
- **Неполные credentials — тоже "не настроено":** `login` задан, а
  `password` пуст/`None` (или наоборот) → трактуется как некорректная
  конфигурация авторизации, push пропускается с одним WARNING (не
  отправляется Basic Auth с пустым паролем).
- **Строгая проверка успеха:** `allow_redirects=False`, ожидается ровно
  HTTP 204.
- **Таймауты — узкий tuple** `(connect=2, read=3)`. Без ретраев самого
  push'а.
- **URL строится терпимо к формату `host`:** если `conn.host` уже содержит
  схему — используется как есть (парсится через `urlsplit`, не строковым
  `startswith`); иначе собирается из `schema`/`host`/`port`. Trailing slash
  обрезается перед `/loki/api/v1/push`. Отсутствующий/пустой `host` и
  неподдерживаемая схема (например, `ftp://`) — трактуются как ошибка
  резолва (WARNING один раз, push отключается) — см. тесты Task 1.
- **Поля события — allowlist, не гарантия отсутствия PII.** `error`/
  `exception` не льются в Loki как есть — только `error_code` (int|None),
  `error_message`/`exception_message`/`exception_type` — строки, обрезанные
  до 300 символов (`_truncate`). **Важно (уточнение по итогам ревью):** это
  ограничение объёма и происхождения (allowlist конкретных полей), а **не**
  content-редакция — `error_message` и текст исключения — свободный текст от
  Avito/Python рантайма, обрезка не удаляет потенциально чувствительное
  содержимое из этого текста, только ограничивает его размер. 429-заголовки
  (`rate_limit_limit`/`rate_limit_remaining`) тоже обрезаются `_truncate`
  (лимит 32 символа — это ожидаемо короткие числа/строки, обрезка — защита
  от неожиданно длинного/аномального значения заголовка).

### `_extract_calls(data) -> tuple[list[dict], bool]` (в `hooks/avito.py`)

Рефакторинг существующей инлайновой логики `get_calls`. **Проверяет не
только контейнер, но и элементы** — это было упущено в предыдущей версии
плана: `{"calls": [null]}` раньше classifицировался бы как валидный (список
есть), а затем ронял `AttributeError` в `_map_record`/пагинации при попытке
вызвать `.get(...)` на `None`.

```python
def _extract_calls(data: dict) -> tuple[list[dict], bool]:
    """Return (calls, shape_ok) from a raw callsByTime response body.

    Handles both the documented `{"calls": [...]}` shape and the actual
    `{"result": {"calls": [...]}}` shape Avito returns in practice.
    `shape_ok=False` when: the unwrapped payload isn't a dict, `calls` is
    absent/not a list, or any element of `calls` isn't itself a dict.
    Diagnostic + gatekeeping flag — `_make_request` raises whenever this is
    False (see below), so callers downstream of a successful `_make_request`
    call always see `shape_ok=True` in practice.
    """
    payload = data.get("result", data)
    calls = payload.get("calls") if isinstance(payload, dict) else None
    shape_ok = isinstance(calls, list) and all(isinstance(c, dict) for c in calls)
    return (calls if shape_ok else []), shape_ok
```

`get_calls` заменяет свою инлайновую строку на `calls, _ = _extract_calls(data)`
— эта функция теперь фактически всегда видит `shape_ok=True`, потому что
`_make_request` (см. ниже) раньше бросает исключение на `shape_ok=False` и
`get_calls` эту страницу никогда не получает. Оставлено как есть (не
упрощено до "просто взять calls") — единая точка правды о формате ответа
для обоих потребителей, defense-in-depth на случай, если политика
`_make_request` когда-нибудь изменится.

### `account_id` — инстанс-кэш, без изменения сигнатур

```python
# в AvitoHook.__init__:
self._resolved_account_id: str | None = None
self._account_id_resolved: bool = False

def _ensure_account_id(self) -> str | None:
    """Resolve and cache account_id once per hook instance (mirrors _ensure_credentials).

    Note: this caches for the lifetime of the AvitoHook instance, not per
    get_calls() call (current inline code resolves fresh every get_calls()
    call). In practice a hook instance is constructed once per operator
    execute() and get_calls() is called once — identical outcome — but a
    hypothetically reused hook instance across multiple get_calls() calls
    would now retain the first-resolved account_id. This mirrors how
    credentials/token are already cached for the hook's lifetime.
    """
    if not self._account_id_resolved:
        self._resolved_account_id = self._resolve_account_id()
        self._account_id_resolved = True
    return self._resolved_account_id
```

`get_calls` заменяет `account_id = self._resolve_account_id()` на
`account_id = self._ensure_account_id()`. `_make_request` читает
`self._resolved_account_id` напрямую при формировании события. Никаких
новых параметров у `_make_request`/`_request_calls_page`.

### `_make_request` — одно событие на попытку, эмиссия в `finally`, единая политика ошибок формы

```python
def _summarize_error(error: object) -> tuple[int | None, str | None]:
    """Allowlist extractor for the `error` field: only `code`/`message`, truncated.

    Defensive against non-dict `error` values — must not itself raise and
    mask the real AirflowException.
    """
    if isinstance(error, dict):
        code = error.get("code") if isinstance(error.get("code"), int) else None
        message = error.get("message")
        return code, (_truncate(str(message)) if message is not None else None)
    return None, _truncate(str(error))


def _bounded_header(value: str | None) -> str | None:
    return _truncate(value, limit=32) if value else None


def _make_request(self, token: str, offset: int, datetime_from: str) -> dict:
    url = "https://api.avito.ru/cpa/v2/callsByTime"
    headers = {"Authorization": f"Bearer {token}", "X-Source": "airflow-provider-avito"}
    body = {"dateTimeFrom": datetime_from, "limit": _PAGE_LIMIT, "offset": offset}
    max_attempts = len(_BACKOFF_DELAYS) + 1

    for attempt in range(max_attempts):
        event: dict = {
            "schema_version": 1,
            "outcome": "unknown",
            "offset": offset,
            "date_time_from": datetime_from,
            "attempt": attempt + 1,
            "max_attempts": max_attempts,
            "account_id": self._resolved_account_id,
            "http_status": None,
            "duration_ms": None,
            "calls_count": None,
            "calls_shape_ok": None,
            "error_code": None,
            "error_message": None,
            "exception_type": None,
            "exception_message": None,
            "rate_limit_limit": None,
            "rate_limit_remaining": None,
        }
        started = time.monotonic()
        event["sent_at"] = datetime.now(timezone.utc).isoformat()
        retry_delay: float | None = None  # set only for a non-final retryable response
        try:
            try:
                resp = requests.post(url, json=body, headers=headers, timeout=30)
            except requests.RequestException as e:
                event["duration_ms"] = round((time.monotonic() - started) * 1000)
                event["outcome"] = "network_error"
                event["exception_type"] = type(e).__name__
                event["exception_message"] = _truncate(str(e))
                raise AirflowException(f"Request to {url} failed: {e}") from e

            event["duration_ms"] = round((time.monotonic() - started) * 1000)
            event["http_status"] = resp.status_code

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError:  # requests.exceptions.JSONDecodeError subclasses ValueError
                    event["outcome"] = "invalid_json"
                    raise AirflowException(f"Avito API returned non-JSON body for {url}")
                if not isinstance(data, dict):
                    event["outcome"] = "unexpected_shape"
                    raise AirflowException(f"Avito API returned unexpected JSON type for {url}")

                # error takes priority over shape — an error response may legitimately omit
                # `calls` entirely; unchanged from current behaviour (top-level `error` only)
                error = data.get("error")
                if error:
                    event["outcome"] = "api_error"
                    event["error_code"], event["error_message"] = _summarize_error(error)
                    raise AirflowException(f"Avito API returned HTTP-200 with error: {error}")

                calls, shape_ok = _extract_calls(data)
                event["calls_shape_ok"] = shape_ok
                if not shape_ok:
                    event["outcome"] = "unexpected_shape"
                    log.warning(
                        "Avito callsByTime response has an unexpected shape "
                        "(missing/non-list 'calls', or non-dict elements); response_key_count=%d",
                        len(data),
                    )
                    raise AirflowException(f"Avito API returned an unexpected response shape for {url}")

                event["calls_count"] = len(calls)
                event["outcome"] = "success"
                return data

            if resp.status_code == 401:
                event["outcome"] = "auth_error"
                raise _AvitoAuthError("Avito API returned 401 Unauthorized")

            if resp.status_code == 429:
                event["rate_limit_limit"] = _bounded_header(resp.headers.get("X-RateLimit-Limit"))
                event["rate_limit_remaining"] = _bounded_header(resp.headers.get("X-RateLimit-Remaining"))

            if resp.status_code in _RETRY_STATUSES:
                event["outcome"] = "retryable_error"
                if attempt < max_attempts - 1:
                    retry_delay = _BACKOFF_DELAYS[attempt]
                else:
                    raise AirflowException(
                        f"Avito API returned {resp.status_code} for {url} (attempt {attempt + 1})"
                    )
            else:
                event["outcome"] = "http_error"
                raise AirflowException(f"Avito API error {resp.status_code} for {url}: {resp.text[:200]}")
        finally:
            if self._loki is not None:
                try:
                    self._loki.push(event)
                except Exception:
                    # Defense in depth: LokiClient.push is contracted to never raise, but a
                    # raise here would otherwise replace the exception in flight (including
                    # _AvitoAuthError) — must never happen either way.
                    log.debug("Diagnostic push raised unexpectedly; ignoring", exc_info=True)

        # Only reached for the non-final retryable-status branch (retry_delay was set);
        # push has already happened above, sleep happens *after* the diagnostic event —
        # not before it, so a Loki outage doesn't add delay before the event is visible.
        time.sleep(retry_delay)
```

Изменения относительно ревизии 3 (важно):

- **Единая политика для аномальной формы ответа**: и невалидный JSON, и
  JSON-не-словарь, и malformed/отсутствующий `calls`, и `calls` с не-dict
  элементами — **все** ветки теперь бросают `AirflowException`. Раньше план
  сам себе противоречил (Overview обещал исключение, псевдокод для одного
  из случаев тихо возвращал `data` и позволял `get_calls` завершиться с
  частичными результатами без единого сигнала).
- **Порядок проверок внутри 200-ветки**: сначала `error` (не изменилось —
  ровно как сегодня), потом форма `calls` — так ответ с `error`, но без
  `calls` вообще, не ошибочно классифицируется как `unexpected_shape`
  (это ожидаемая форма ответа при ошибке).
- **`time.sleep` вынесен из `try/finally`**: раньше `sleep` предшествовал
  `continue` внутри `try`, из-за чего Loki-событие эмитилось только *после*
  паузы в 1/2/4 секунды. Теперь `finally` (и, соответственно, push)
  срабатывает сразу по определении исхода, `sleep` — уже после выхода из
  `try/finally`, естественным падением на следующую итерацию цикла (без
  явного `return`/`continue` в retry-ветке вообще — предыдущий баг с
  `return` этим тоже устранён иначе, чем в ревизии 3, но результат тот же:
  ретраи работают).
- `max_attempts` вынесен в переменную, `attempt < max_attempts - 1` — то же
  сравнение, что и раньше (`attempt < len(_BACKOFF_DELAYS)`), просто без
  дублирования выражения.

### `operators/calls.py`

```python
template_fields = ("date_from", "date_to", "avito_conn_id", "loki_conn_id")

def __init__(self, *, ..., loki_conn_id: str | None = None, **kwargs) -> None:
    ...
    self.loki_conn_id = loki_conn_id

def execute(self, context) -> list[CallRecord]:
    loki_client = (
        LokiClient(
            conn_id=self.loki_conn_id,
            context={
                "dag_id": self.dag_id,
                "task_id": self.task_id,
                "dag_run_id": context["run_id"],
                "try_number": context["ti"].try_number,
                "map_index": context["ti"].map_index,
            },
        )
        if self.loki_conn_id
        else None
    )
    hook = AvitoHook(
        avito_conn_id=self.avito_conn_id,
        account_id=self.account_id,
        loki=loki_client,
    )
    ...
```

`map_index` теперь включён (в предыдущей ревизии был сознательно опущен как
YAGNI — но он живёт в теле события, не в labels, поэтому не имеет цены по
кардинальности и снимает потенциальную неоднозначность корреляции для
будущего dynamic task mapping, даже если сейчас оператор им не пользуется).

### Что не делаем (сознательно, YAGNI)

- Никаких ретраев самого push'а в Loki, никакой очереди/батчинга.
- `hooks/loki.py` не регистрируется в `get_provider_info()`.
- Заголовки собираем только на 429 (`X-RateLimit-*`).
- `_fetch_token` (второй HTTP-вызов хука, за OAuth2-токеном) не
  инструментируется — не связан с диагностируемым инцидентом, не имеет
  постраничной природы.
- Событие не различает "первый вызов `_make_request`" от "повторный вызов
  после 401-рефреша" отдельным полем — оба видны как `attempt=1` с разными
  `sent_at`, различимо по времени в Grafana.
- `limit` (тело события) не включаем — константа `_PAGE_LIMIT=1000`, не
  несёт диагностической ценности.
- `received_at` отдельным полем не включаем — тривиально выводится из
  `sent_at + duration_ms`; хранение отдельно смешивало бы wall-clock и
  monotonic-based источники под видом согласованных величин.
- **Multi-tenant Loki (`X-Scope-OrgID`) не поддерживается.** Целевая
  инфраструктура (см. Post-Completion) — single-tenant или auth-gateway,
  сам проставляющий tenant. Если понадобится multi-tenant — добавляется как
  ещё одно bounded-поле из connection `extra` в будущей версии, не блокирует
  текущий scope.
- **`LokiClient` не потокобезопасен** — намеренно, соответствует остальной
  модели состояния `AvitoHook` в этом проекте (см. Solution Overview).

## What Goes Where

- **Implementation Steps**: код `hooks/loki.py`, изменения `hooks/avito.py` и
  `operators/calls.py`, юнит-тесты, обновление README/README_RU/CHANGELOG/CONTEXT.
- **Post-Completion**: создание реальной Loki Connection в проде Airflow,
  включение `loki_conn_id` в конкретных DAG'ах — внешние репозитории.

## Implementation Steps

### Task 1: Модуль `hooks/loki.py` — `LokiClient`

**Files:**
- Create: `airflow_provider_avito/hooks/loki.py`
- Create: `tests/test_loki.py`

- [ ] реализовать `LokiClient(conn_id, context)` с методом `push(event: dict)` как описано в Solution Overview: wire-формат, merge `{**self._context, **event}`, `time.time_ns()` как timestamp записи, `json.dumps(..., default=str)`
- [ ] `push()` целиком обёрнут в один `try/except Exception` — гарантированно никогда не бросает наружу
- [ ] connection и target (URL/auth/`is_https`) резолвятся через `BaseHook.get_connection(conn_id)`, лениво, один раз, кэш на экземпляре; HTTPS-проверка через `urllib.parse.urlsplit(url).scheme.lower() == "https"`
- [ ] circuit breaker: `_fail_once(msg, exc_info=False)` — первый вызов логирует WARNING и выставляет `self._disabled=True`; повторные вызовы `push()` — no-op без каких-либо HTTP-попыток
- [ ] HTTPS-required-if-auth: если итоговый URL не `https://`, а `login` задан — push пропускается, `_fail_once`
- [ ] неполные credentials (`login` без `password` или наоборот) — трактуются как "не настроено", push пропускается, `_fail_once`
- [ ] строгая проверка успеха: `allow_redirects=False`, ожидание ровно HTTP 204
- [ ] таймаут `(2, 3)` (connect, read), без ретраев самого push'а
- [ ] `_build_target` корректно обрабатывает `host`, уже содержащий схему, обрезает trailing slash; пустой `host` и неподдерживаемая схема (например `ftp://`) — трактуются как ошибка резолва
- [ ] написать тесты: успешный push (HTTP 204) — правильный URL/labels (только `service`)/тело (`context`+`event` смёржены, event побеждает при явно сконструированной коллизии ключей в тесте)
- [ ] написать тесты: HTTP 200 (не 204) от Loki → неуспех, один warning
- [ ] написать тесты: `login` задан + URL не https → push не отправляется (`requests.post` не вызван), warning
- [ ] написать тесты: `login` задан, `password` пуст/`None` → push не отправляется, warning
- [ ] написать тесты: `host` уже содержит `https://` → используется как есть, не задваивается схема; вариант с портом (`https://host:3100`); вариант с trailing slash
- [ ] написать тесты: пустой `host` и неподдерживаемая схема (`ftp://...`) → push не отправляется, warning
- [ ] написать тесты: после первого сбоя (`requests.post` бросает) — второй `push()` не делает `requests.post` снова (circuit breaker), не логирует повторный warning
- [ ] написать тесты: `BaseHook.get_connection` бросает исключение → `push` не бросает, один warning
- [ ] написать тесты: `event` с несериализуемым значением → `push` не бросает
- [ ] написать тесты: `_truncate` обрезает длинные строки, не трогает короткие
- [ ] запустить тесты — должны проходить перед задачей 2

### Task 2: `_extract_calls` — общий хелпер разбора списка звонков

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] вынести `_extract_calls(data) -> tuple[list[dict], bool]` (module-level), включая проверку, что каждый элемент `calls` — словарь (не только что сам `calls` — список)
- [ ] заменить инлайновую распаковку в `get_calls` на вызов `_extract_calls`
- [ ] написать тесты: `_extract_calls` на форме `{"calls": [...]}`, на форме `{"result": {"calls": [...]}}`, на отсутствующем `calls`, на `calls` не-списком, на `data["result"]` не-словарём, на `calls` списком с не-dict элементом (например, `[null]` или `["str"]`) — во всех "плохих" случаях `shape_ok=False`, `calls=[]`
- [ ] написать/обновить тесты `get_calls` на обычное поведение (early-stop по дате, фильтрация по `date_from`/`date_to`) — не изменилось
- [ ] запустить тесты — должны проходить перед задачей 3

### Task 3: `account_id` — инстанс-кэш на `AvitoHook`

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] добавить `self._resolved_account_id`/`self._account_id_resolved` в `AvitoHook.__init__` и метод `_ensure_account_id()` как описано в Solution Overview
- [ ] заменить `account_id = self._resolve_account_id()` в `get_calls` на `account_id = self._ensure_account_id()`
- [ ] написать тесты: `_ensure_account_id()` вызывает `_resolve_account_id()` ровно один раз при повторных вызовах
- [ ] написать тесты: ошибка при резолве (single-форма, чтение коннекшена падает) по-прежнему пробрасывается наружу из `get_calls`
- [ ] запустить тесты — должны проходить перед задачей 4

### Task 4: Событие на каждую попытку `_make_request` — единая политика ошибок формы

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [ ] добавить параметр `loki: LokiClient | None = None` в `AvitoHook.__init__`, сохранить как `self._loki`
- [ ] реализовать `_summarize_error(error)` (guard на `isinstance(error, dict)`) и `_bounded_header(value)` как в Solution Overview
- [ ] переписать `_make_request` по образцу псевдокода в Solution Overview: единая политика "любая аномальная форма 200-ответа → `AirflowException`" (invalid_json / non-dict / malformed-calls / non-dict-элемент calls — все ветки), проверка `error` **до** проверки формы `calls`, `time.sleep` вне `try/finally` (push до сна, не после), defense-in-depth `try/except` вокруг `self._loki.push(event)` в `finally`
- [ ] расширить `_mock_response` в `tests/test_hook.py` до `_mock_response(status_code, json_data=None, headers=None)` с `resp.headers = headers or {}`
- [ ] **важно:** в новых тестах патчить `self._loki`/`LokiClient.push` отдельно от `requests.post`
- [ ] написать тесты: успех (200, calls) → `outcome="success"`, `calls_count`/`calls_shape_ok` верные, `account_id` из `self._resolved_account_id`
- [ ] написать тесты: HTTP-200 с `error` (dict) → `outcome="api_error"`, `error_code`/`error_message` заполнены и обрезаны, `AirflowException` бросается
- [ ] написать тесты: HTTP-200 с `error`, не dict → `_summarize_error` не бросает, `AirflowException` бросается
- [ ] написать тесты: HTTP-200 с `error` **и одновременно** отсутствующим/malformed `calls` → классифицируется как `outcome="api_error"` (не `unexpected_shape` — error имеет приоритет)
- [ ] написать тесты: HTTP-200 с невалидным JSON → `outcome="invalid_json"`, событие запушено, `AirflowException` бросается
- [ ] написать тесты: HTTP-200 с JSON не-объектом → `outcome="unexpected_shape"`, `AirflowException` бросается
- [ ] написать тесты: HTTP-200 валидный dict без `error`, но без `calls`/`calls` не список/`calls` с не-dict элементом → `outcome="unexpected_shape"`, `AirflowException` бросается (это и есть исправленный дефект ревизии 3 — ранее тихо возвращался успех)
- [ ] написать тесты: 401 → `outcome="auth_error"`, `_AvitoAuthError` по-прежнему бросается
- [ ] написать тесты: `requests.RequestException` → `outcome="network_error"`, `http_status=None`, `exception_type`/`exception_message` заполнены, `duration_ms` не `None`
- [ ] написать тесты: retry-статус (503) с последующим успехом (через реальный HTTP-мокинг, не мок `_make_request`) → ретраи по-прежнему работают, `push` вызван на каждую попытку **до** соответствующего `time.sleep` (проверить порядок вызовов через мок с side_effect/call_args_list), `attempt`/`max_attempts` корректны
- [ ] написать тесты: 4 исчерпанных 503 подряд → ровно 4 события, последнее с `attempt == max_attempts`, `AirflowException` бросается
- [ ] написать композитный тест через `_request_calls_page` (не мокая `_make_request`): 401 → успешный рефреш → 200 — ровно два события (`auth_error`, `success`)
- [ ] написать композитный тест через `_request_calls_page`: 401 → рефреш → снова 401 — ровно два события с `outcome="auth_error"`, `AirflowException` бросается
- [ ] написать тесты: 429 → `rate_limit_limit`/`rate_limit_remaining` заполнены и обрезаны (через `_mock_response(..., headers=...)`)
- [ ] написать тесты: `self._loki.push` кидает исключение (`side_effect=Exception`) → исходный `AirflowException`/`_AvitoAuthError` по-прежнему пробрасывается наружу неизменным
- [ ] написать тесты: `loki=None` → `push` не вызывается вовсе
- [ ] написать тест сквозного сценария: `get_calls` с single-формой (`login="X"`) на успешном ответе → запушенное событие содержит `account_id="X"`; аналогично multi-форма с явным селектором
- [ ] запустить полный `tests/test_hook.py` — все существующие тесты по-прежнему проходят без изменений сигнатур
- [ ] запустить тесты — должны проходить перед задачей 5

### Task 5: Проброс `loki_conn_id` через `AvitoCallsOperator`

**Files:**
- Modify: `airflow_provider_avito/operators/calls.py`
- Modify: `tests/test_operator.py` (переиспользовать `_make_operator()`/`_make_context()`, расширить `_make_context()` опциональным `ti` с `try_number`/`map_index`, не ломая существующие вызовы без аргументов)

- [ ] добавить параметр `loki_conn_id: str | None = None` в `AvitoCallsOperator.__init__`, сохранить как атрибут, добавить в `template_fields`
- [ ] в `execute()` сконструировать `LokiClient` (если `loki_conn_id` задан) с контекстом `dag_id=self.dag_id`, `task_id=self.task_id`, `dag_run_id=context["run_id"]`, `try_number=context["ti"].try_number`, `map_index=context["ti"].map_index`, передать в `AvitoHook(..., loki=loki_client)`
- [ ] обновить существующий `test_operator_passes_account_id_to_hook` под новую сигнатуру вызова `AvitoHook(...)` (добавить `loki=None`)
- [ ] написать тест: `template_fields` содержит `"loki_conn_id"`
- [ ] написать тесты: `loki_conn_id` задан → `AvitoHook` получает не-`None` `loki`, а `LokiClient` сконструирован с правильным `conn_id`/`context` (мокнуть `LokiClient`)
- [ ] написать тесты: `loki_conn_id` не передан → `AvitoHook` получает `loki=None`, `LokiClient` не конструируется
- [ ] запустить полный `tests/test_operator.py`
- [ ] запустить тесты — должны проходить перед задачей 6

### Task 6: Verify acceptance criteria

- [ ] проверить, что все требования из Overview реализованы: событие на каждую попытку, пока клиент не отключён circuit breaker'ом; единая политика "аномальная форма 200-ответа → `AirflowException`" без исключений; без данных звонков; только `service` в labels; allowlist на error/exception с truncate (не content-редакция — задокументировано честно); HTTPS-required-if-auth; строгая проверка 204
- [ ] проверить edge cases: `loki_conn_id=None`/`loki=None` не делает доп. HTTP-вызовов; сбой Loki (включая гипотетический баг в `LokiClient.push`) не роняет `get_calls`/`execute()` и не маскирует исходные исключения; malformed-ответ Avito **всегда** даёт понятный `AirflowException`, никогда — тихий частичный успех
- [ ] перепроверить актуальную версию для CHANGELOG: `git tag --sort=-creatordate | head -1`
- [ ] запустить полный набор тестов: `pytest`
- [ ] убедиться, что все `outcome`-ветки (`success`/`api_error`/`auth_error`/`retryable_error`/`http_error`/`network_error`/`invalid_json`/`unexpected_shape`) покрыты тестами, включая композитные 401-рефреш и retry-exhaustion сценарии

### Task 7: [Final] Обновить документацию

- [ ] добавить новую версионную секцию в `CHANGELOG.md` (версия по факту Task 6). `### Added` — новая диагностика; `### Changed` — HTTP-200 с невалидным JSON или любой другой неожиданной формой тела (включая malformed/отсутствующий `calls`) теперь всегда даёт `AirflowException` с понятным текстом вместо сырого Python-исключения или тихого частичного результата
- [ ] обновить `README.md`: `loki_conn_id`, формат Loki Connection (HTTPS обязателен при заданном login), пример конфигурации, "опционально, по умолчанию выключено", какие поля в событии, честная оговорка про allowlist+truncate (не content-редакция), упомянуть отсутствие поддержки multi-tenant Loki
- [ ] обновить `README_RU.md` синхронно
- [ ] дополнить `CONTEXT.md`: `LokiClient.push` в "Key seams" (best-effort, никогда не бросает, circuit breaker), строка в "Error policies"; отметить `_extract_calls`/malformed-response handling как намеренное изменение поведения
- [ ] явно зафиксировать: `examples/bq_and_s3_multi_account_dag.py` не модифицируется
- [ ] переместить этот файл плана в `docs/plans/completed/`

## Post-Completion
*Требует ручных действий вне этого репозитория*

**Внешние системы:**
- создать реальный Airflow Connection для Loki в проде (`realcombi.mgcom.ru`)
  с корректным `host` (HTTPS!) /`login`/`password`; минимально необходимые
  права (только запись логов), не общий admin-токен; подтвердить, что целевой
  Loki/Grafana Cloud instance single-tenant или сам проставляет tenant
  (см. "Что не делаем" — multi-tenant `X-Scope-OrgID` не поддержан)
- включить `loki_conn_id` в конкретных DAG'ах (например `osnova_prices_avito`
  в `project-osnova`) — вне этого репо
- после включения — проверить в Grafana Explore (LogQL по
  `service="airflow-provider-avito"`), что события доходят, тело парсится,
  оценить кардинальность/объём за сутки

## История ревью

1. **Ревизия 1 → внутренний auto-review**: доступ к `context["dag"]`/
   `context["task"]` (ломало тесты оператора), отсутствие общего хелпера для
   `calls_count`, противоречие timing-полей, отсутствие `None`-фильтрации
   labels. Исправлено в ревизии 1.
2. **Ревизия 1 → независимый `codex exec` review**: репозиторий отставал на
   31 коммит от origin (включая переименование `cabinet_id`→`account_id`),
   плюс: пропуск событий на malformed-ответах, скрытое изменение поведения
   через вложенный `error`, неограниченные PII-поля, Basic Auth поверх HTTP,
   нестрогая проверка успеха push'а, синхронная задержка без учёта
   таймаут-бюджета, высокая кардинальность labels, потерянные 429-заголовки,
   брутальный URL-билдер. → **Ревизия 2**: инъекция одним объектом
   `LokiClient`, только `service` в labels, allowlist на error/exception,
   HTTPS-required, строгая проверка 204.
3. **Ревизия 2 → повторный внутренний auto-review**: `return` вместо
   `continue` в псевдокоде retry-ветки, незащищённый `finally: push(event)`,
   неописанный wire-формат Loki, `_extract_calls` меняла поведение сильнее,
   чем заявлено, два смысла `outcome="unexpected_shape"`, неоднозначный
   circuit breaker, `account_id`-параметр через сигнатуры методов
   противоречил конвенции проекта. → **Ревизия 3**: все пункты исправлены.
4. **Ревизия 3 → повторный независимый `codex exec` review**: подтвердил,
   что `return`/`finally`-баги реально исправлены и wire-формат API-валиден,
   но нашёл новое — план сам себе противоречил в политике для malformed
   `calls` (Overview обещал исключение, псевдокод тихо возвращал частичный
   успех), `_extract_calls` не проверяла элементы списка (`{"calls":
   [null]}` проходил бы как успех и падал позже сырым исключением),
   отсутствие композитных HTTP-уровневых тестов для 401-рефреша, неясная
   семантика merge контекста в `LokiClient.push`, отсутствие упоминания
   multi-tenant Loki, push после (не до) `sleep` в ретраях, переоценённая
   PII-гарантия (truncate ≠ редакция контента), слишком узкая тестовая
   матрица для URL/auth. → **Ревизия 4 (этот файл)**: все пункты исправлены
   — единая политика ошибок формы, `_extract_calls` проверяет элементы,
   явный merge-код, честная формулировка про allowlist/truncate,
   `sleep` вынесен из `try/finally`, добавлены composite-тесты и
   расширенная тестовая матрица, задокументирована непотокобезопасность и
   отсутствие multi-tenant поддержки.
