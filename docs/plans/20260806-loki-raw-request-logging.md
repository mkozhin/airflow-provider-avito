# Диагностическое логирование сырых request/response callsByTime в Loki

> **Ревизия 7 — финальная, план готов к реализации.** См. секцию "История
> ревью" в конце файла — коротко: ревизия 5 сделала фичу строго аддитивной,
> ревизия 6 закрыла утечку сырого тела через `exception_message` и lifetime-кэш
> `account_id`, ревизия 7 закрывает два последних блокера (не-строковый
> `error["message"]` и proxy-credentials в тексте сетевого исключения) и
> вносит остальные согласованные мелочи прямо в чек-листы задач.
> **Дальнейшие раунды ревью не планируются** — следующий шаг `/planning:exec`.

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

**Результат, control flow и семантика исключений не меняются — ни при
включённом Loki, ни при выключенном.** Ответ с пустым `calls: []` по-прежнему означает «звонков за
период нет»: таска зелёная, файл не создаётся, `get_calls` возвращает `[]`.
Ответ без ключа `calls` / с `calls: null` по-прежнему трактуется как пустая
страница (`payload.get("calls") or []` в `get_calls` не трогается). Формы,
которые сегодня роняют таску сырым Python-исключением (`{"result": null}`,
`{"calls": [null]}`, невалидный JSON), продолжают ронять её тем же
исключением того же типа — диагностика их только фиксирует.

Причина такого решения: ноль звонков — легитимный ответ, а не признак сбоя,
и различить «реально не было звонков» от «API отдал невнятное» по одному
ответу нельзя в принципе. Именно это различие и решается диагностикой в Loki
(поле `calls_shape_ok`, `outcome`, тайминги), а не изменением control flow.
Если по накопленным в Grafana данным окажется, что аномальные формы реально
приходят, — политика падений станет отдельным осознанным решением на фактах.

**Два инварианта, обязательных для всех задач ниже:**

1. **Событие фиксирует, что произошло, но никогда не влияет на control flow.**
   Ни один новый `raise`, ни одна подмена типа исключения, ни один новый `if`,
   меняющий ветвление. Единственный наблюдаемый эффект, лежащий вне этого
   инварианта, — wall-clock: синхронный push добавляет к попытке около
   `connect 2` с плюс `read 3` с тишины между полученными байтами (тело ответа
   не читается вовсе), пока circuit breaker не отключит клиента. Суммарного
   дедлайна у `requests` нет: сервер, отдающий байты с паузами меньше 3 с,
   удерживает push дольше этой суммы. Контракт «1 запрос в минуту» при этом не
   нарушается — задержка только увеличивает паузу между запросами.
2. **Ни один байт сырого тела ответа и ни одно поле вне allowlist не попадают
   в Loki** — включая косвенные пути через тексты исключений (см. "Политика
   содержимого события").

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
      его один раз за вызов и передаёт в `_map_record`; **этот порядок не
      меняется** — план лишь дополнительно сохраняет результат в поле для
      диагностики.
    - `get_calls` (строка ~429) содержит инлайновую распаковку
      `payload = data.get("result", data); calls = payload.get("calls") or []`
      — **не изменяется этим планом** (см. Solution Overview:
      `_summarize_calls` — отдельная диагностическая функция). Единственная
      правка в `get_calls` — присваивание уже резолвленного значения в
      `self._resolved_account_id` рядом с существующей строкой резолва;
      распаковка ответа и control flow остаются нетронутыми.
    - `CALL_FIELDS` — 18 полей (`account_id` первым).
    - **Новые импорты, которые понадобятся:** `from datetime import datetime,
      timezone` (для `sent_at`) и `LokiClient` под `TYPE_CHECKING` (модуль
      `hooks/loki.py` не импортирует `hooks/avito.py` — цикла нет; аннотации
      уже отложенные благодаря `from __future__ import annotations`).
  - `airflow_provider_avito/operators/calls.py` — `AvitoCallsOperator.execute()`
    создаёт `AvitoHook(avito_conn_id=..., account_id=...)`; сюда добавится
    конструирование `LokiClient`. `BaseOperator` даёт `self.task_id` и
    property `self.dag_id` (безопасно без привязки к DAG, возвращает
    `f"adhoc_{self.owner}"` — `airflow/models/abstractoperator.py:164`,
    проверено на Airflow 2.11.2). `context["ti"].try_number`/`.map_index`
    дают номер попытки таски и индекс маппинга (`-1`, если не mapped).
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
      которых требует Task 5 (см. ниже).
    - `TestGetCalls` (строка ~360) мокает `_make_request`/`_request_calls_page`,
      а не HTTP-уровень — новая инструментация этих тестов не касается.
    - `test_account_id_is_required_argument` (строка ~283-288): у
      `_map_record` намеренно нет default для `account_id`.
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

## Текущее поведение на пустом/аномальном ответе (базовая линия, которую сохраняем)

| Тело ответа HTTP-200 | Что происходит сегодня — и после этого плана |
|---|---|
| `{"calls": []}` | `calls=[]` → `break` → 0 звонков, файл не создаётся, таска SUCCESS |
| `{"result": {"calls": []}}` | то же самое |
| `{"result": {}}` (нет ключа `calls`) | `or []` → `break` → 0 звонков, таска SUCCESS |
| `{}` / `{"calls": null}` | то же — 0 звонков, таска SUCCESS |
| `{"calls": "abc"}` / `{"calls": {...}}` / `{"calls": 5}` | непустой не-список переживает `or []` → `AttributeError`/`TypeError` в `get_calls` на early-stop проверке → таска FAILED |
| `{"result": null}` | `AttributeError` в `get_calls` (`payload.get`) → таска FAILED |
| `{"calls": [null]}` | `AttributeError` в `get_calls` на early-stop проверке `c.get("startTime")` (`avito.py:464`) → таска FAILED |
| невалидный JSON | `JSONDecodeError` в `_make_request` → таска FAILED |
| `{"error": {...}}` | `AirflowException` в `_make_request` → таска FAILED |

Диагностика различает эти случаи полями события (`outcome`,
`calls_shape_ok`, `calls_count`, `exception_type`), не меняя ни одной строки
итогового столбца.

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
  account_id читается из поля, заполняемого в `get_calls`.

## Testing Strategy

- **Unit-тесты**: новый `tests/test_loki.py`, `tests/test_hook.py`,
  существующий `tests/test_operator.py` (дополняется).
- `requests.post` мокается для Avito-запросов как и раньше; push в Loki
  мокается отдельно, через `LokiClient.push`.
- Для сценариев 401-рефреша и исчерпания ретраев (Task 5) тесты идут через
  **реальный HTTP-уровень** (`requests.post` с несколькими откликами через
  `side_effect`), а не через мок `_make_request` целиком — иначе новая
  инструментация (сборка события, вызов `push`) не проверяется вовсе.
- **Privacy-негативные тесты** (Task 3 и Task 4): в теле ответа/в тексте
  ошибки размещаются маркерные строки (номер телефона, `recordUrl`, длинное
  `error.details`, секрет) — тест утверждает, что ни один маркер не
  встречается в сериализованном payload, который получил бы Loki.
- **Тесты инварианта поведения** (Task 5): для каждой формы ответа из
  таблицы базовой линии сравниваются `type(exc)`, `str(exc)` и
  `type(exc.__cause__)` в трёх конфигурациях — `loki=None`, рабочий
  `LokiClient.push`, падающий `push` (`side_effect=Exception`). Плюс
  success-путь: при падающем `push` `_make_request` всё равно возвращает тело.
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

### Политика содержимого события (allowlist и его границы)

Событие состоит **только** из полей фиксированного списка (см. псевдокод
`_make_request`). Сырое тело ответа, заголовки кроме двух `X-RateLimit-*`,
записи о звонках и объект `error` целиком в Loki не попадают. Практические
следствия, которые обязаны соблюдать все задачи:

- **`error` → только `error_code` (int|None) и `error_message` (str|None,
  обрезано).** Прочие ключи объекта `error` (в т.ч. вложенные `details`,
  `payload`, `trace`) не извлекаются. Если `error` не словарь — в
  `error_message` пишется описание типа (`"<non-dict error: list>"`), а не
  сериализованное значение. **Симметрично для `message` внутри `error`:**
  значение принимается, только если его тип — ровно `str`; любой другой
  (dict, list, число, подкласс `str`) описывается как
  `"<non-str message: dict>"`. Без этого вложенный объект уходил бы в Loki
  сериализованным — тот же обход allowlist, только на уровень глубже.
- **Строки берутся ровно по типу `str`, не по `isinstance`.** Это касается
  `message` внутри `error`, значений заголовков (`_bounded_header`) и `msg`
  внутри ошибки разбора JSON (`_decoder_position`): подкласс `str`
  переопределяет истинность, длину и срез — те самые операции, на которых
  стоит `_truncate`, — и его исключение внутри инструментированного `try`
  подменило бы исходное.
- **`exception_message` заполняется только для `invalid_json`, и только
  когда о сбое сообщил стандартный декодер.** Значение собирается
  `_decoder_position` из атрибутов `json.JSONDecodeError` (`msg`, `lineno`,
  `colno`, `pos` — каждый используется только в своём типе), а не берётся из
  `str(exc)`: `"Expecting value: line 1 column 1 (char 0)"`. Текстовая часть
  берётся только из allowlist `_DECODER_MESSAGES` — девяти литералов, которые
  стандартный декодер (C-сканер и чистый Python-сканер вместе) выдаёт
  дословно; любая другая формулировка пишется как `_DECODER_MESSAGE_OTHER`
  (`"<other decoder message>"`) с той же позицией. Это обязательно: часть
  сообщений чистый Python-сканер форматирует вокруг символа из документа
  (`Invalid \escape: 'q'`, `Invalid control character '\t' at`), и без
  allowlist символ тела ушёл бы в Loki. Координаты (`line`/`column`/`char`)
  безопасны всегда — они отсчитаны в документе, но ничего из него не несут.
  Ошибка разбора любого иного происхождения (сторонний декодер,
  response-объект неизвестной природы) может процитировать разбираемый текст
  — для неё пишется только `exception_type`.
  Для всех остальных исходов пишется только `exception_type`:
  - `api_error` / `http_error`: тексты строятся из тела ответа —
    `AirflowException(f"...HTTP-200 with error: {error}")` вбирает объект
    `error` целиком, `AirflowException(f"...: {resp.text[:200]}")` вбирает
    срез сырого тела.
  - `network_error`: текст `requests.RequestException` **не является
    безопасным**, вопреки интуиции. `ProxyError`/`ConnectionError` встраивают
    в сообщение URL прокси из окружения, а он в корпоративной сети часто
    имеет вид `http://user:password@proxy:3128`. Обрезка ограничила бы объём,
    но не убрала бы секрет. Исход и так однозначно описан парой
    `outcome="network_error"` + `exception_type` (`ConnectTimeout`,
    `ProxyError`, `SSLError` и т.д.), чего для диагностики достаточно.
  - Прочее: исход описан парой `outcome` + `http_status` +
    `error_code`/`error_message`.
- **`_record_exception` (сеть безопасности) пишет только `exception_type`** —
  сознательно, поскольку для произвольного перехваченного исключения
  происхождение текста неизвестно.
- **Правило для реализатора:** прежде чем записать в событие любую строку,
  производную от внешнего источника, ответить на вопрос «может ли этот текст
  содержать что-то, чего я не выбирал?». Если да — писать тип, а не значение.
- **Allowlist ≠ content-редакция.** `error_message` — свободный текст от
  Avito; обрезка ограничивает его объём, но не удаляет из него потенциально
  чувствительное содержимое. Это честная граница гарантии, и она
  документируется в README.

### `LokiClient` (в `hooks/loki.py`)

**Wire-формат** (Loki push API, `POST {url}`, `Content-Type: application/json`):

```python
def push(self, event: dict) -> None:
    if self._disabled:
        return
    try:
        target = self._resolve()  # cached (url, auth); None if the connection is unusable
        if target is None:        # _resolve has already logged and disabled the client
            return
        url, auth = target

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
        resp = requests.post(
            url, json=payload, auth=auth, timeout=(2, 3), allow_redirects=False, stream=True
        )
        # The status is the whole answer: a successful push has no body, and streaming
        # means an unexpected one is dropped at the socket instead of being read into
        # the task's memory on the task's time.
        resp.close()
        if resp.status_code != 204:
            raise ValueError(f"Loki push returned {resp.status_code} (expected 204)")
    except Exception as e:
        # The type, not the text: a ProxyError or ConnectionError embeds the
        # environment's proxy URL, credentials included.
        self._fail_once(f"push failed with {type(e).__name__}")
```

- **Ранний выход по `self._disabled` — первой строкой `push`**, до любого
  резолва и любой HTTP-попытки. Circuit breaker должен быть виден в коде
  явно, а не подразумеваться внутри `_resolve()`.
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
- **`push(event: dict) -> None` поглощает любой сбой диагностики** — вся
  операция обёрнута в один `try/except Exception`. Критично: `_make_request`
  вызывает `push` из `finally` (см. ниже), и исключение внутри `finally`
  заменяет исходное — сбой диагностики не имеет права подменить
  `AirflowException`/`_AvitoAuthError` на себя.
  **Наружу проходит только остановка самой таски:** `KeyboardInterrupt`,
  `SystemExit` и Airflow-исключения управления таской (`AirflowTaskTimeout`
  от `execution_timeout`, `AirflowTaskTerminated` от обработчика SIGTERM)
  наследуются от `BaseException`, а не от `Exception`. Они означают, что
  таску останавливают, а не что упала Loki: проглотить такое — оставить
  таску жить после момента, когда она обязана умереть (сигнал и таймер
  срабатывают один раз).
- **Connection и target резолвятся через `BaseHook.get_connection(conn_id)`**
  (module-level style, как в `get_accounts`), лениво при первом `push`;
  на экземпляре кэшируется пара `(url, auth)`. Проверки конфигурации —
  полнота credentials и HTTPS-required-if-auth — живут в `_resolve`, где
  выполняются один раз за жизнь клиента; `push` получает либо готовую пару,
  либо `None` (клиент уже отключён).
- **Circuit breaker: `_fail_once(...)` логирует WARNING только на первый
  вызов** за жизнь экземпляра и сразу выставляет `self._disabled=True`;
  дальнейшие `push()` возвращаются на первой строке. Формулировка
  acceptance-критерия: **"push вызывается на каждую попытку HTTP-запроса,
  пока клиент не отключился circuit breaker'ом"**, не безусловно на каждую
  попытку — после первого сбоя дальнейшие вызовы `push()` являются no-op
  намеренно. Без этого сбойная Loki добавляла бы до ~8 попыток на страницу
  (4 ретрая × до 2 вызовов `_make_request` на 401-рефреш), каждая ценой
  полного таймаута push'а.
- **HTTPS обязателен, если задан login/password.** Если итоговый URL не
  `https://` (сравнение через `urllib.parse.urlsplit(url).scheme.lower()`,
  не через `str.startswith` — регистронезависимо и корректно для host,
  переданного уже с явной схемой), а `login` при этом задан — push
  пропускается целиком с одним WARNING.
- **Неполные credentials — тоже "не настроено":** `login` задан, а
  `password` пуст/`None` (или наоборот — `password` без `login`) →
  трактуется как некорректная конфигурация авторизации, push пропускается с
  одним WARNING (не отправляется Basic Auth с пустым паролем).
- **Строгая проверка успеха:** `allow_redirects=False`, ожидается ровно
  HTTP 204.
- **Таймауты — узкий tuple** `(connect=2, read=3)`: 2 с на соединение и 3 с
  на тишину между полученными байтами. Это не суммарный дедлайн — сервер,
  отдающий ответ по капле, удерживает push дольше. Поэтому `stream=True` и
  `resp.close()` сразу после проверки статуса: тело ответа не скачивается
  вовсе, читается только статусная строка. Без ретраев самого push'а.
- **URL строится терпимо к формату `host`:** если `conn.host` уже содержит
  схему — используется как есть (парсится через `urlsplit`, не строковым
  `startswith`); иначе собирается из `schema`/`host`/`port`. Trailing slash
  обрезается перед `/loki/api/v1/push`. Отсутствующий/пустой `host` и
  неподдерживаемая схема (например, `ftp://`) — трактуются как ошибка
  резолва (WARNING один раз, push отключается) — см. тесты Task 1.
- **Схема никогда не угадывается.** Если `host` задан без схемы **и**
  `conn.schema` пуст — это ошибка резолва, а не повод подставить `http`:
  WARNING один раз, push отключается. Молчаливый дефолт `http` в связке с
  правилом «HTTPS обязателен при заданном login» дал бы худший из возможных
  исходов — корректно настроенный по мнению пользователя коннекшен, который
  тихо ничего не отправляет. Текст WARNING обязан называть причину и способ
  исправления: `use https://host in Host, or set Schema`.

### `_truncate` — где живёт и его контракт

`_truncate` объявляется **module-level в `hooks/avito.py`**, рядом с
единственными потребителями (`_summarize_error`, `_bounded_header`).
`hooks/loki.py` его не использует и не импортирует — кросс-модульного
импорта приватного имени не возникает.

```python
def _truncate(value: str, limit: int = _TEXT_LIMIT) -> str:
    """Bound a free-text diagnostic string to at most *limit* characters.

    The ellipsis counts toward the limit, so the result never exceeds it.
    """
    if limit <= 0:
        return ""
    if len(value) <= limit:
        return value
    return value[: limit - 1] + "…"
```

### `_summarize_calls(data) -> tuple[int | None, bool, str]` (в `hooks/avito.py`)

Чисто диагностическая функция: считает записи в сырой странице и оценивает
форму ответа. **Не используется в `get_calls` и ни на что не влияет** —
результат уходит только в поля события.

```python
def _summarize_calls(data: object) -> tuple[int | None, bool, str]:
    """Return (calls_count, shape_ok, payload_kind) for a raw body — diagnostics only.

    Mirrors the unwrapping `get_calls` performs: both the documented
    `{"calls": [...]}` shape and the `{"result": {"calls": [...]}}` shape Avito
    returns in practice. Never raises and never influences control flow.

    `shape_ok=False` when the unwrapped payload isn't a dict, `calls` is
    absent/not a list, or any element of `calls` isn't itself a dict.
    `calls_count` is None whenever there is no list to count.

    `payload_kind` is a bounded label separating bodies that share the same
    counts but not the same fate downstream: "dict" — get_calls unwraps the body
    and reads a page out of it, an absent/null/empty `calls` being an empty page;
    "calls_non_list" — `calls` holds a non-empty value that is not a list, which
    get_calls keeps and iterates; "result_non_dict" — `result` holds something
    other than a dict; "non_dict" — the body itself isn't a dict. The last three
    make get_calls raise (AttributeError/TypeError), so in Grafana they mark a
    failed run rather than a quiet zero.
    """
    if not isinstance(data, dict):
        return None, False, "non_dict"
    payload = data.get("result", data)
    if not isinstance(payload, dict):
        return None, False, "result_non_dict"
    calls = payload.get("calls")
    if not isinstance(calls, list):
        return None, False, "dict" if _reads_as_empty_page(calls) else "calls_non_list"
    return len(calls), all(isinstance(c, dict) for c in calls), "dict"
```

`_reads_as_empty_page(calls)` answers the truthiness question `get_calls` asks
with `payload.get("calls") or []`, and answers it without raising: a value whose
own `__bool__` raises makes that line raise too, so it belongs to the loud half.

`get_calls` **не изменяется** в части разбора ответа: строки
`payload = data.get("result", data)` / `calls = payload.get("calls") or []`
остаются как есть, вместе со всеми их сегодняшними последствиями (отсутствующий
`calls` = пустая страница; `{"result": null}` = `AttributeError`).

### `account_id` для события — без нового долгоживущего состояния

Резолв остаётся ровно там же и с той же частотой, что сейчас: один раз на
каждый вызов `get_calls`. Добавляется только сохранение результата в поле,
которое читает `_make_request`.

```python
# в AvitoHook.__init__:
self._resolved_account_id: str | None = None

# в get_calls, вместо существующей строки:
account_id = self._resolve_account_id()
self._resolved_account_id = account_id  # the value diagnostic events report
```

Никакого кэша на время жизни экземпляра, никакого boolean-sentinel: повторный
`get_calls()` резолвит account_id заново, как и сегодня, и обновляет поле.

**`_make_request` читает `self._resolved_account_id` напрямую** — намеренно:
`_resolve_account_id` в single-форме читает коннекшен и может бросить, а
диагностика не имеет права инициировать операцию, способную упасть, и тем
более менять момент падения. При прямом вызове
`_request_calls_page`/`_make_request` (тесты, будущие потребители) в событии
окажется `None` — приемлемо для диагностического поля.

### `_make_request` — одно событие на попытку, эмиссия в `finally`, control flow не меняется

```python
def _summarize_error(error: object) -> tuple[int | None, str | None]:
    """Allowlist extractor for the `error` field: only `code`/`message`, truncated.

    Values of an unexpected type are described by their type rather than
    serialized, at both levels — a non-dict `error` and a non-str `message` —
    so no unvetted content reaches the diagnostic event. Defensive against odd
    values: must not itself raise and mask the real AirflowException.
    """
    if not isinstance(error, dict):
        return None, f"<non-dict error: {type(error).__name__}>"
    raw_code = error.get("code")
    code = raw_code if type(raw_code) is int else None  # `type(...) is int` excludes bool
    message = error.get("message")
    if message is None:
        return code, None
    if type(message) is not str:
        return code, f"<non-str message: {type(message).__name__}>"
    return code, _truncate(message)


def _bounded_header(value: object) -> str | None:
    """Bound a response header value; only a value of exactly type `str` is copied.

    Anything else is described by its type: converting an unknown object would run
    its own `__str__`, and a `str` subclass owns the truthiness, length and slicing
    used below. Sits on the path that decides whether a 429 is retried, so it never
    raises.
    """
    if value is None:
        return None
    if type(value) is not str:
        return f"<non-str header: {type(value).__name__}>"
    if not value:
        return None
    return _truncate(value, limit=_HEADER_LIMIT)


#: Literals the standard decoder (C scanner and pure-Python scanner alike) reports
#: verbatim; each names the parse failure without quoting the document. The
#: pure-Python scanner formats two of its messages around a character taken from the
#: document (`Invalid \escape: 'q'`, `Invalid control character '\t' at`), so anything
#: outside this set becomes `_DECODER_MESSAGE_OTHER`.
_DECODER_MESSAGES = frozenset({
    "Expecting value",
    "Expecting ',' delimiter",
    "Expecting ':' delimiter",
    "Expecting property name enclosed in double quotes",
    "Extra data",
    "Unterminated string starting at",
    "Invalid control character at",
    "Invalid \\escape",
    "Invalid \\uXXXX escape",
})

_DECODER_MESSAGE_OTHER = "<other decoder message>"


def _decoder_position(exc: BaseException) -> str | None:
    """Describe where JSON decoding gave up, or return None when unknowable.

    Only `json.JSONDecodeError` is described, and only through wording chosen in
    advance: the message is copied when it is one of `_DECODER_MESSAGES` and replaced
    by `_DECODER_MESSAGE_OTHER` otherwise, so no character of the parsed document can
    reach the event through the text; the coordinates are counted in the document and
    carry nothing from it. The value is rebuilt from the exception's own attributes
    rather than from its `__str__`, each attribute used only at the exact type it is
    expected in. Any other ValueError may quote what it was parsing and is left to
    `exception_type` alone.
    """
    if not isinstance(exc, json.JSONDecodeError):
        return None
    msg = getattr(exc, "msg", None)
    lineno = getattr(exc, "lineno", None)
    colno = getattr(exc, "colno", None)
    pos = getattr(exc, "pos", None)
    known = type(msg) is str and msg in _DECODER_MESSAGES
    text = msg if known else _DECODER_MESSAGE_OTHER
    if type(lineno) is int and type(colno) is int and type(pos) is int:
        text = f"{text}: line {lineno} column {colno} (char {pos})"
    return _truncate(text)


def _record_exception(event: dict, exc: BaseException) -> None:
    """Stamp the exception's type onto the event, keeping the first one recorded.

    Only the type: exception texts reaching this point embed the API's `error`
    object, a slice of the raw response body, or — for network failures — the
    environment's proxy URL, credentials included. The event's allowlist keeps
    all of that out of Loki. The one outcome whose text is safe by construction
    (`invalid_json`) fills `exception_message` itself.
    """
    if event["exception_type"] is None:
        event["exception_type"] = type(exc).__name__


def _make_request(self, token: str, offset: int, datetime_from: str) -> dict:
    url = "https://api.avito.ru/cpa/v2/callsByTime"
    headers = {"Authorization": f"Bearer {token}", "X-Source": "airflow-provider-avito"}
    body = {"dateTimeFrom": datetime_from, "limit": _PAGE_LIMIT, "offset": offset}
    max_attempts = len(_BACKOFF_DELAYS) + 1

    for attempt in range(max_attempts):
        # _new_event owns the full field list of schema version 1 (including `sent_at`),
        # so the key set of a pushed event is the same whatever happens to the request.
        event = _new_event(
            offset=offset,
            datetime_from=datetime_from,
            attempt=attempt + 1,
            max_attempts=max_attempts,
            account_id=self._resolved_account_id,
        )
        started = time.monotonic()
        retry_delay: float | None = None  # set only for a non-final retryable response
        try:
            try:
                resp = requests.post(url, json=body, headers=headers, timeout=30)
            except requests.RequestException as e:
                _stamp_duration(event, started)
                event["outcome"] = "network_error"
                # Type only: the message can carry the environment's proxy URL,
                # credentials included.
                _record_exception(event, e)
                raise AirflowException(f"Request to {url} failed: {e}") from e

            _stamp_duration(event, started)
            event["http_status"] = resp.status_code

            if resp.status_code == 200:
                try:
                    data = resp.json()
                except ValueError as e:  # requests.exceptions.JSONDecodeError subclasses ValueError
                    event["outcome"] = "invalid_json"
                    # Position and kind of the parse failure when the standard decoder
                    # reported it, None otherwise; the safety net stamps the type.
                    event["exception_message"] = _decoder_position(e)
                    raise  # bare re-raise: the exception the caller sees is unchanged

                # Counts, shape and the provisional outcome — including
                # `unexpected_error` for a non-dict body, whose classification has to
                # happen before the `data.get` below raises on it, exactly as today.
                _classify_ok_body(event, data)

                error = data.get("error")  # unchanged: a non-dict body raises here, as today
                if error:
                    event["outcome"] = "api_error"
                    event["error_code"], event["error_message"] = _summarize_error(error)
                    raise AirflowException(f"Avito API returned HTTP-200 with error: {error}")
                return data

            if resp.status_code == 401:
                event["outcome"] = "auth_error"
                raise _AvitoAuthError("Avito API returned 401 Unauthorized")

            if resp.status_code == 429:
                _record_rate_limit(event, resp)  # the two documented X-RateLimit-* headers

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
        except BaseException as e:
            # Safety net: record what escaped, then let the original exception through
            # untouched — type, message and traceback are the caller's contract.
            # `BaseException` so an interrupted attempt is classified too: the push in
            # `finally` runs for those as well, and `outcome` must never reach Loki as
            # the placeholder "unknown".
            _record_exception(event, e)
            if event["outcome"] == _OUTCOME_UNKNOWN:
                event["outcome"] = "unexpected_error"
            raise
        finally:
            if self._loki is not None:
                try:
                    self._loki.push(event)
                except Exception as push_error:
                    # Defense in depth: a raise here would replace the exception in
                    # flight. The type, not the text or a traceback — an unexpected push
                    # failure can carry the environment's proxy URL, credentials
                    # included. Task-control interruptions derive from BaseException and
                    # travel on.
                    log.debug("Diagnostic push raised %s; ignoring", type(push_error).__name__)

        # Only reached for the non-final retryable-status branch (retry_delay was set);
        # push has already happened above, sleep happens *after* the diagnostic event —
        # not before it, so a Loki outage doesn't add delay before the event is visible.
        time.sleep(retry_delay)
```

Свойства этого варианта:

- **Ни одного нового `raise`.** Каждое исключение, покидающее
  `_make_request`, — то же самое, что и сегодня: `AirflowException` на
  RequestException / api-error / retry-exhaustion / прочем статусе,
  `_AvitoAuthError` на 401, `JSONDecodeError` на нечитаемом теле (голый
  `raise`), `AttributeError` на не-dict теле (`data.get` не защищён guard'ом
  намеренно — иначе падение переехало бы в `get_calls`).
- **Классификация не-dict тела происходит до `data.get`**, поэтому
  `outcome="unexpected_error"` реально достижим, а не перекрыт
  provisional-значением.
- **`_classify_ok_body` (а внутри него `_summarize_calls`) вызывается до
  `data.get("error")`**, чтобы поля `calls_count`/`calls_shape_ok` попали в
  событие даже когда следующая строка бросает. `error` при этом перекрывает
  provisional-outcome — ответ с `error`, но без `calls`, классифицируется как
  `api_error`, а не `empty_shape`.
- **`except BaseException` — сеть безопасности, не обработчик.** Он только
  дописывает `exception_type` и уточняет `outcome`, после чего `raise`
  пробрасывает оригинал. Ни один сценарий не проглатывается — включая
  остановку таски: её событие тоже уходит с осмысленным `outcome`, а само
  исключение летит дальше.
- **`time.sleep` вне `try/finally`**: push происходит сразу по определении
  исхода, пауза 1/2/4 с — уже после эмиссии события, естественным падением
  на следующую итерацию цикла.
- Набор `outcome`: `success` / `empty_shape` / `api_error` / `auth_error` /
  `retryable_error` / `http_error` / `network_error` / `invalid_json` /
  `unexpected_error`.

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

`context["ti"]` читается только внутри условного выражения, вычисляемого
лишь при заданном `loki_conn_id` — существующие тесты оператора с
`_make_context()` без ключа `ti` продолжают работать без изменений.

`map_index` включён: он живёт в теле события, не в labels, поэтому не имеет
цены по кардинальности и снимает потенциальную неоднозначность корреляции
для будущего dynamic task mapping.

### Что не делаем (сознательно, YAGNI)

- **Не меняем поведение при пустом и при аномальном ответе.** Никаких новых
  падений: `calls: []`, отсутствующий `calls`, `calls: null` — по-прежнему
  «страниц больше нет», таска зелёная. Решение «падать ли на аномальной
  форме» откладывается до появления реальных данных в Grafana.
- Не «улучшаем» тексты существующих исключений и не подменяем сырые
  `JSONDecodeError`/`AttributeError` на `AirflowException` — это тоже
  изменение наблюдаемого поведения (тип исключения виден в алертах и в
  логах Airflow), а диагностической ценности не добавляет.
- **Не кэшируем account_id на время жизни хука** — резолв остаётся
  per-`get_calls`, как сейчас; диагностике достаточно поля, обновляемого на
  каждом вызове.
- **Circuit breaker отключает диагностику после первого же сбоя push, и
  fallback-записи события в логи Airflow нет.** Это осознанный компромисс,
  рассмотренный и подтверждённый на ревью: порог «N сбоев подряд» добавил бы
  до 15 с к странице, гарантии доставки всё равно не дал бы, а дублирование
  события в `log.warning` противоречит решению «мониторим Loki, а не логи
  Airflow». Принимаемая цена: если сбой Avito совпал с недоступностью Loki,
  у прогона не остаётся диагностической записи. Не пересматривать без новых
  фактов из эксплуатации.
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

- [x] реализовать `LokiClient(conn_id, context)` с методом `push(event: dict)` как описано в Solution Overview: wire-формат, merge `{**self._context, **event}`, `time.time_ns()` как timestamp записи, `json.dumps(..., default=str)`
- [x] первая строка `push()` — `if self._disabled: return` (circuit breaker виден явно, до резолва и до любой HTTP-попытки)
- [x] `push()` целиком обёрнут в один `try/except Exception` — поглощает любой сбой диагностики; наружу проходит только остановка самой таски (`KeyboardInterrupt`/`SystemExit`/`AirflowTaskTimeout`/`AirflowTaskTerminated` — они от `BaseException`)
- [x] connection и target (URL/auth/`is_https`) резолвятся через `BaseHook.get_connection(conn_id)`, лениво, один раз, кэш на экземпляре; HTTPS-проверка через `urllib.parse.urlsplit(url).scheme.lower() == "https"`
- [x] circuit breaker: `_fail_once(msg)` — первый вызов логирует WARNING (тип пойманного исключения, без traceback: текст сетевой ошибки может нести proxy URL с credentials) и выставляет `self._disabled=True`; повторные вызовы `push()` — no-op без каких-либо HTTP-попыток
- [x] HTTPS-required-if-auth: если итоговый URL не `https://`, а `login` задан — push пропускается, `_fail_once`
- [x] неполные credentials (`login` без `password` **и** `password` без `login`) — трактуются как "не настроено", push пропускается, `_fail_once`
- [x] строгая проверка успеха: `allow_redirects=False`, ожидание ровно HTTP 204
- [x] таймаут `(2, 3)` (connect, read — read бьёт по тишине между байтами, суммарного дедлайна нет), `stream=True` и `resp.close()` сразу после проверки статуса — тело ответа не скачивается; без ретраев самого push'а
- [x] `_build_target` корректно обрабатывает `host`, уже содержащий схему, обрезает trailing slash; пустой `host` и неподдерживаемая схема (например `ftp://`) — трактуются как ошибка резолва
- [x] `_build_target`: `host` без схемы **и** пустой `conn.schema` → ошибка резолва (без догадки `http`), WARNING называет причину и способ исправления
- [x] написать тесты: успешный push (HTTP 204) — правильный URL/labels (только `service`)/тело (`context`+`event` смёржены, event побеждает при явно сконструированной коллизии ключей в тесте)
- [x] написать тесты: успешный Basic Auth по HTTPS — `requests.post` получает `auth=(login, password)`
- [x] написать тесты: вызов `requests.post` идёт с `timeout=(2, 3)` и `allow_redirects=False`
- [x] написать тесты: HTTP 200 (не 204) от Loki → неуспех, один warning
- [x] написать тесты: `login` задан + URL не https → push не отправляется (`requests.post` не вызван), warning
- [x] написать тесты: `login` задан, `password` пуст/`None` → push не отправляется, warning; **и симметрично** `password` задан без `login` → push не отправляется, warning
- [x] написать тесты: обычный `host` без схемы + `schema`/`port` из коннекшена → корректный собранный URL
- [x] написать тесты: `host` без схемы + пустой `schema` → push не отправляется, один warning с указанием причины
- [x] написать тесты: `host` уже содержит `https://` → используется как есть, не задваивается схема; вариант с портом (`https://host:3100`); вариант с trailing slash
- [x] написать тесты: пустой `host` и неподдерживаемая схема (`ftp://...`) → push не отправляется, warning
- [x] написать тесты: после первого сбоя (`requests.post` бросает) — второй `push()` не делает `requests.post` снова (circuit breaker), не логирует повторный warning
- [x] написать тесты: `BaseHook.get_connection` бросает исключение → `push` не бросает, один warning
- [x] написать тесты: `event` с несериализуемым значением → `push` не бросает
- [x] запустить тесты — должны проходить перед задачей 2

### Task 2: `_summarize_calls` / `_truncate` — диагностические хелперы

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить module-level `_truncate(value, limit=300)` в `hooks/avito.py` — многоточие входит в лимит, результат **никогда** длиннее `limit`; `limit <= 0` → `""`
- [x] добавить module-level `_summarize_calls(data) -> tuple[int | None, bool, str]` как в Solution Overview: никогда не бросает, поддерживает обе формы ответа, проверяет и контейнер, и элементы списка, возвращает bounded `payload_kind`
- [x] **`get_calls` не изменяется** — убедиться, что инлайновая распаковка `payload.get("calls") or []` осталась нетронутой
- [x] написать тесты `_summarize_calls`: `{"calls": [ {...} ]}` → `(1, True, "dict")`; `{"result": {"calls": []}}` → `(0, True, "dict")`; отсутствующий `calls` → `(None, False, "dict")`; пустой не-список в `calls` (`None`, `""`, `{}`, `0`) → `(None, False, "dict")`; непустой не-список в `calls` (`"abc"`, `{"a": 1}`, `5`) → `(None, False, "calls_non_list")`; `{"result": None}` и `{"result": []}` → `(None, False, "result_non_dict")`; `data` не словарь (список/строка/`None`) → `(None, False, "non_dict")`; `{"calls": [None]}` и `{"calls": ["x"]}` → `(1, False, "dict")`
- [x] написать тест: `payload_kind` принимает только четыре значения (`dict`/`calls_non_list`/`result_non_dict`/`non_dict`) — это bounded-поле, не производное от тела ответа
- [x] написать тесты `_truncate`: короткая строка не меняется; строка ровно в `limit` не меняется; длинная обрезается и `len(result) == limit` (не `limit + 1`); `limit=32` для заголовков; `limit=0` → `""`
- [x] запустить тесты — должны проходить перед задачей 3

### Task 3: Event helpers и политика содержимого

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] реализовать `_summarize_error(error)`: не-dict `error` → `(None, "<non-dict error: TYPE>")`; `message` не ровно типа `str` → `(code, "<non-str message: TYPE>")`; `code` принимается только при `type(code) is int` (исключает `bool`); **ни в одной ветке значение не сериализуется**; функция никогда не бросает
- [x] реализовать `_bounded_header(value)` (лимит 32)
- [x] реализовать `_record_exception(event, exc)` — пишет **только** `exception_type`, и только если он ещё не заполнен
- [x] написать тесты `_summarize_error`: обычный `{"code": 1002, "message": "..."}`; `code` не int → `None`; `code=True` (bool) → `None`; отсутствующий `message` → `None`; длинный `message` обрезан; не-dict `error` (список/строка/объект) → описание типа, **не** содержимое; `error` с лишними ключами (`details`, `trace`, `payload`) → эти ключи в результат не попадают
- [x] написать privacy-тест: `error = {"code": 1, "message": "ok", "details": {"phone": "+79001234567", "secret": "SEKRET"}}` → ни `+79001234567`, ни `SEKRET` не встречаются в `_summarize_error(...)`
- [x] написать privacy-тест на вложенный `message`: `error = {"code": 1, "message": {"phone": "+79001234567", "secret": "SEKRET"}}` → результат равен `(1, "<non-str message: dict>")`, маркеры отсутствуют; аналогично для `message` списком
- [x] написать тесты `_record_exception`: `exception_message` остаётся `None` даже для исключения с длинным текстом; первый записанный `exception_type` не перезаписывается вторым вызовом
- [x] запустить тесты — должны проходить перед задачей 4

### Task 4: Инструментация `_make_request` — одиночные исходы

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить импорты `from datetime import datetime, timezone` и `LokiClient` под `TYPE_CHECKING`
- [x] добавить параметр `loki: LokiClient | None = None` в `AvitoHook.__init__`, сохранить как `self._loki`; там же инициализировать `self._resolved_account_id: str | None = None`
- [x] в `get_calls` рядом с существующей строкой резолва добавить `self._resolved_account_id = account_id` (частота резолва не меняется, кэша на время жизни хука нет)
- [x] инструментировать `_make_request` по образцу псевдокода: событие на попытку, эмиссия в `finally`, классификация не-dict тела **до** `data.get("error")`, `except Exception` как сеть безопасности с голым `raise`, `time.sleep` вне `try/finally` (push до сна), defense-in-depth `try/except` вокруг `self._loki.push(event)`
- [x] `exception_message` заполняется **только** в ветке `invalid_json`, и только когда о сбое сообщил стандартный декодер (`_decoder_position`); во всех прочих исходах, включая `network_error`, остаётся `None` (текст сетевого исключения может содержать proxy URL с credentials)
- [x] **проверить построчно, что ни одна ветка не изменила control flow**: тип и текст каждого исключения, а также точка возврата `return data` — те же, что до изменений
- [x] расширить `_mock_response` в `tests/test_hook.py` до `_mock_response(status_code, json_data=None, headers=None)` с `resp.headers = headers or {}`
- [x] **важно:** в новых тестах патчить `self._loki`/`LokiClient.push` отдельно от `requests.post`
- [x] написать тесты: успех (200, `calls` со словарями) → `outcome="success"`, `calls_count`/`calls_shape_ok` верные, `account_id` из `self._resolved_account_id`
- [x] написать тесты: 200 с `{"calls": []}` и с `{"result": {"calls": []}}` → `outcome="success"`, `calls_count=0`, `_make_request` **возвращает тело** (не бросает)
- [x] написать тесты: 200 без ключа `calls` (`{}`, `{"result": {}}`, `{"calls": None}`) → `outcome="empty_shape"`, `calls_count=None`, `calls_shape_ok=False`, `payload_kind="dict"`, тело возвращается
- [x] написать тесты: 200 с непустым не-списком в `calls` (`{"calls": "abc"}`, `{"calls": {"1": {...}}}`, `{"result": {"calls": 5}}`) → `outcome="empty_shape"`, `payload_kind="calls_non_list"`, `calls_count=None`, тело возвращается (падение произойдёт в `get_calls`)
- [x] написать тесты: 200 с `{"result": None}` / `{"result": []}` → `outcome="empty_shape"`, `payload_kind="result_non_dict"`, тело возвращается (падение произойдёт в `get_calls`, уже после push — именно поэтому `payload_kind` и нужен, чтобы в Grafana отличить такой прогон от тихого нуля)
- [x] написать тесты: 200 с `{"calls": [None]}` → `outcome="empty_shape"`, `calls_count=1`, `calls_shape_ok=False`, тело возвращается (падение остаётся в `get_calls`, как и раньше)
- [x] написать тесты: HTTP-200 с `error` (dict) → `outcome="api_error"`, `error_code`/`error_message` заполнены и обрезаны, `exception_message is None`, `AirflowException` (как и раньше)
- [x] написать тесты: HTTP-200 с `error`, не dict → событие содержит описание типа, `AirflowException` тот же
- [x] написать тесты: HTTP-200 с `error` **и одновременно** отсутствующим `calls` → `outcome="api_error"` (error перекрывает `empty_shape`)
- [x] написать тесты: HTTP-200 с невалидным JSON → `outcome="invalid_json"`, `exception_message` заполнено, наружу летит **исходный** `ValueError`/`JSONDecodeError` (не `AirflowException`)
- [x] написать тесты: HTTP-200 с JSON не-объектом (список) → `outcome="unexpected_error"`, `calls_shape_ok=False`, `payload_kind="non_dict"`, наружу летит `AttributeError` (как и раньше)
- [x] написать тесты: 401 → `outcome="auth_error"`, `_AvitoAuthError` по-прежнему бросается
- [x] написать тесты: не-retry статус 400 **с включённым Loki** → `outcome="http_error"`, `http_status=400`, `exception_message is None`, `AirflowException` тот же
- [x] написать тесты: `requests.RequestException` → `outcome="network_error"`, `http_status=None`, `exception_type` заполнен, **`exception_message is None`**, `duration_ms` не `None`
- [x] написать privacy-тест: `requests.exceptions.ProxyError("...http://user:SEKRET@proxy:3128...")` → `SEKRET` не встречается в `json.dumps(event)`
- [x] написать тесты: 429 → `rate_limit_limit`/`rate_limit_remaining` заполнены и обрезаны (через `_mock_response(..., headers=...)`)
- [x] написать **privacy-тест уровня события**: ответ 200 с `error`, содержащим маркеры (телефон, `recordUrl`, секрет), и `resp.text` с теми же маркерами → в `json.dumps(event)` ни один маркер не встречается; аналогично для 400 с маркерами в `resp.text`
- [x] написать тесты: `loki=None` → `push` не вызывается вовсе
- [x] запустить тесты — должны проходить перед задачей 5

### Task 5: Композитные сценарии и инвариант поведения

**Files:**
- Modify: `tests/test_hook.py`

- [x] написать тесты: retry-статус (503) с последующим успехом (через реальный HTTP-мокинг, не мок `_make_request`) → ретраи по-прежнему работают, `push` вызван на каждую попытку **до** соответствующего `time.sleep` (проверить порядок вызовов через мок с side_effect/call_args_list), `attempt`/`max_attempts` корректны
- [x] написать тесты: 4 исчерпанных 503 подряд → ровно 4 события, последнее с `attempt == max_attempts`, `AirflowException` бросается
- [x] **учесть при написании композитных 401-тестов:** `_request_calls_page` на 401 сбрасывает токен и вызывает `_fetch_token`, который делает **собственный** `requests.post` на `https://api.avito.ru/token/` (`avito.py:239`). При патче глобального `requests.post` этот вызов съест элемент `side_effect`. Замокать `hook._fetch_token` отдельно (как это уже делает `TestRequestCallsPage`) либо маршрутизировать `side_effect` по URL; событий в обоих случаях ровно два — `_fetch_token` не инструментирован
- [x] написать композитный тест через `_request_calls_page` (не мокая `_make_request`): 401 → успешный рефреш → 200 — ровно два события (`auth_error`, `success`)
- [x] написать композитный тест через `_request_calls_page`: 401 → рефреш → снова 401 — ровно два события с `outcome="auth_error"`, `AirflowException` бросается
- [x] написать тесты: `self._loki.push` кидает исключение (`side_effect=Exception`) → исходное исключение пробрасывается наружу неизменным; **и на success-пути** — `_make_request` всё равно возвращает тело
- [x] написать тест-класс «инвариант поведения»: для каждой формы ответа из таблицы базовой линии прогнать три конфигурации (`loki=None`, рабочий `push`, падающий `push`) и сравнить `type(exc)`, `str(exc)` и `type(exc.__cause__)` — либо возвращаемое тело, если исключения нет
- [x] написать тест сквозного сценария: `get_calls` с single-формой (`login="X"`) на успешном ответе → запушенное событие содержит `account_id="X"`; аналогично multi-форма с явным селектором
- [x] написать тест: повторный вызов `get_calls` после смены `login` в коннекшене → второе событие содержит новый `account_id` (резолв не закэширован на время жизни хука)
- [x] запустить полный `tests/test_hook.py` — все существующие тесты по-прежнему проходят **без единой правки** (это и есть проверка аддитивности)
- [x] запустить тесты — должны проходить перед задачей 6

### Task 6: Проброс `loki_conn_id` через `AvitoCallsOperator`

**Files:**
- Modify: `airflow_provider_avito/operators/calls.py`
- Modify: `tests/test_operator.py` (переиспользовать `_make_operator()`/`_make_context()`, расширить `_make_context()` опциональным `ti` с `try_number`/`map_index`, не ломая существующие вызовы без аргументов)

- [x] добавить параметр `loki_conn_id: str | None = None` в `AvitoCallsOperator.__init__`, сохранить как атрибут, добавить в `template_fields`
- [x] в `execute()` сконструировать `LokiClient` (если `loki_conn_id` задан) с контекстом `dag_id=self.dag_id`, `task_id=self.task_id`, `dag_run_id=context["run_id"]`, `try_number=context["ti"].try_number`, `map_index=context["ti"].map_index`, передать в `AvitoHook(..., loki=loki_client)`
- [x] обновить существующий `test_operator_passes_account_id_to_hook` под новую сигнатуру вызова `AvitoHook(...)` (добавить `loki=None`)
- [x] написать тест: `template_fields` содержит `"loki_conn_id"`
- [x] написать тесты: `loki_conn_id` задан → `AvitoHook` получает не-`None` `loki`, а `LokiClient` сконструирован с правильным `conn_id`/`context` (мокнуть `LokiClient`)
- [x] написать тесты: `loki_conn_id` не передан → `AvitoHook` получает `loki=None`, `LokiClient` не конструируется, `context["ti"]` не читается (контекст без ключа `ti` не ломает `execute`)
- [x] запустить полный `tests/test_operator.py`
- [x] запустить тесты — должны проходить перед задачей 7

### Task 7: Verify acceptance criteria

- [x] проверить, что все требования из Overview реализованы: событие на каждую попытку, пока клиент не отключён circuit breaker'ом; без данных звонков; только `service` в labels; HTTPS-required-if-auth; строгая проверка 204
- [x] **проверить инвариант поведения**: наблюдаемое поведение не изменилось ни в одном сценарии — пустой `calls: []` даёт зелёную таску и 0 звонков; отсутствующий/`null` `calls` даёт зелёную таску и 0 звонков; формы, падавшие сырым исключением, падают тем же исключением того же типа и с тем же текстом
- [x] **проверить инвариант содержимого**: перечитать все ветки `_make_request` и убедиться, что в событие не попадает ни `resp.text`, ни объект `error` целиком, ни вложенный не-строковый `message`, ни текст сетевого исключения (proxy URL с credentials), ни текст исключения, построенного из тела ответа; прогнать privacy-тесты Task 3/Task 4
- [x] проверить edge cases: `loki_conn_id=None`/`loki=None` не делает доп. HTTP-вызовов; сбой Loki (включая гипотетический баг в `LokiClient.push`) не роняет `get_calls`/`execute()` и не маскирует исходные исключения
- [x] перепроверить актуальную версию для CHANGELOG: `git tag --sort=-creatordate | head -1` → последний тег `v0.3.1`, новая версия для Task 8 — `0.4.0`
- [x] запустить полный набор тестов: `pytest` — 198 passed
- [x] убедиться, что все `outcome`-ветки (`success`/`empty_shape`/`api_error`/`auth_error`/`retryable_error`/`http_error`/`network_error`/`invalid_json`/`unexpected_error`) покрыты тестами, включая композитные 401-рефреш и retry-exhaustion сценарии

### Task 8: [Final] Обновить документацию

- [x] добавить новую версионную секцию в `CHANGELOG.md` (версия по факту Task 7). Только `### Added` — опциональная диагностика запросов к `callsByTime` в Loki; явно отметить, что поведение экспорта не меняется (секции `### Changed`/`### Fixed` не нужны)
- [x] обновить `README.md`: `loki_conn_id`, формат Loki Connection — рекомендуемый `conn_type=http`, соответствие полей UI Airflow (`Host`/`Schema`/`Port`/`Login`/`Password`), явный пример `Host=https://loki.example.ru` **либо** `Host=loki.example.ru` + `Schema=https` (схема не угадывается, пустая схема = коннекшен не работает), HTTPS обязателен при заданном login, "опционально, по умолчанию выключено", какие поля в событии и что означает каждый `outcome` (в частности `empty_shape` — ответ без распознанного списка `calls`, экспорт трактует его как пустую страницу) и `payload_kind`, политика содержимого (allowlist; `exception_message` только для ошибок разбора JSON; truncate ≠ content-редакция), упомянуть отсутствие поддержки multi-tenant Loki
- [x] обновить `README_RU.md` синхронно
- [x] дополнить `CONTEXT.md`: `LokiClient.push` в "Key seams" (best-effort, поглощает любой сбой диагностики, circuit breaker, остановка таски проходит наружу), строка в "Error policies" о том, что диагностика не влияет на control flow и не выносит содержимое ответа наружу
- [x] явно зафиксировать: `examples/bq_and_s3_multi_account_dag.py` не модифицируется — файл не входит в изменения этой задачи
- [x] переместить этот файл плана в `docs/plans/completed/` — перемещение выполняет harness после завершения всех фаз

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
- **накопить статистику по `outcome`/`calls_shape_ok`** за несколько недель и
  только после этого решать, нужна ли строгая политика падений на аномальной
  форме ответа — отдельным планом, на фактах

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
   `calls`, `_extract_calls` не проверяла элементы списка, отсутствие
   композитных HTTP-уровневых тестов для 401-рефреша, неясная семантика
   merge контекста в `LokiClient.push`, отсутствие упоминания multi-tenant
   Loki, push после (не до) `sleep` в ретраях, переоценённая PII-гарантия
   (truncate ≠ редакция контента), слишком узкая тестовая матрица для
   URL/auth. → **Ревизия 4**: все пункты исправлены, но «единая политика
   ошибок формы» была расширена до «любой аномальный HTTP-200 →
   `AirflowException`».
5. **Ревизия 4 → ревью против актуального кода + решение владельца**:
   строгая политика превращала легитимный ответ без распознанного `calls` в
   красную таску, хотя 0 звонков — валидный результат «за период не было
   данных»; при этом для расследуемого инцидента она бесполезна (ответ
   `{"result": {"calls": []}}` валиден по любой политике и ловится только
   диагностикой). Также: не было указано, в каком модуле живёт `_truncate`;
   circuit breaker не проверялся явно в начале `push()`; не обосновано
   прямое чтение `self._resolved_account_id`; не перечислены новые импорты.
   → **Ревизия 5**: политика падений убрана целиком, добавлен `outcome`
   `empty_shape` и сеть безопасности `unexpected_error`, таблица базовой
   линии поведения, тест-класс на инвариант аддитивности.
6. **Ревизия 5 → независимый `codex exec` review (NEEDS REVISION)**: три
   CRITICAL — (а) `_record_exception` писал `str(exc)`, а тексты
   существующих исключений вбирают объект `error` целиком и `resp.text[:200]`,
   то есть allowlist обходился через чёрный ход; (б) lifetime-кэш
   `account_id` с boolean-sentinel менял семантику повторных `get_calls` и
   был YAGNI ради одного диагностического поля; (в)
   `outcome="unexpected_error"` был недостижим — provisional `empty_shape`
   выставлялся раньше и сеть безопасности его не перезаписывала, из-за чего
   собственный запланированный тест плана упал бы. Плюс MAJOR: `_truncate`
   возвращал `limit + 1` символ; тесты инварианта сравнивали только тип
   результата, а не `str(exc)`/`__cause__`; неполная матрица `LokiClient`
   (password без login, Basic Auth по HTTPS, host без схемы, timeout/redirect
   флаги, `http_error` с включённым Loki); слишком крупная Task 4. MINOR:
   неверно указанное место падения для `{"calls": [null]}` и формулировка
   «байт-в-байт» про `get_calls`. → **Ревизия 6 (этот файл)**: добавлена
   секция "Политика содержимого события", `exception_message` пишется только
   для `network_error`/`invalid_json`, `_summarize_error` описывает не-dict
   `error` типом, `_record_exception` пишет только тип; lifetime-кэш заменён
   присваиванием поля в `get_calls` (частота резолва не меняется);
   классификация не-dict тела перенесена до `data.get`; `_truncate` считает
   многоточие в лимит; добавлены privacy-негативные тесты, расширенная
   матрица `LokiClient`, сравнение `str(exc)`/`__cause__` в тестах
   инварианта; задачи перенумерованы (Task 4 разбита на 3/4/5), базовая
   линия и формулировки уточнены.
7. **Ревизия 6 → внутренний `plan-review` + арбитраж независимым `codex exec`**:
   ревьюер дал NEEDS REVISION с одним CRITICAL, пятью MAJOR и семью MINOR;
   арбитр прошёл по списку и вынес вердикт по каждому пункту. **MUST-FIX (2):**
   (а) `_summarize_error` брал `str(message)` без проверки типа — вложенный
   объект в `error["message"]` уходил бы в Loki сериализованным, тот же обход
   allowlist, что закрывался в ревизии 6, только на уровень глубже;
   (б) ветка `network_error` была объявлена безопасной для записи `str(exc)`,
   хотя `ProxyError`/`ConnectionError` встраивают в текст proxy URL из
   окружения — в корпоративной сети часто с credentials.
   **REJECT (4):** дробление Task 1/4 (задачи логически цельные, объём — от
   матрицы тестов), порог/fallback для circuit breaker (осознанный компромисс,
   зафиксирован в "Что не делаем"), место `LokiClient` в `hooks/`, секция
   Progress Tracking. **Внесено по ходу (6):** запрет угадывать схему при
   пустом `conn.schema`, предупреждение о `_fetch_token` в композитных
   401-тестах, bounded-поле `payload_kind`, уточнение формулировки инварианта
   (wall-clock растёт), `conn_type` и поля UI в README, `type(code) is int`
   вместо `isinstance` (исключает `bool`).
   → **Ревизия 7 (этот файл)** — финальная, дальнейшие раунды ревью не
   планируются.
