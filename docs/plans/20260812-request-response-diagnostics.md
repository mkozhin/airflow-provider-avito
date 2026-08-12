# Уровень логирования, реальный запрос и сырой ответ в диагностическом событии

> **Ревизия 8.** Учтены находки внутреннего `plan-review` (ревизии 2, 4, 6, 8) и
> независимого `codex exec` (ревизии 3, 5, 7). Ключевое в этой ревизии:
> `_bounded_body` читает **срез сырых байт**, а не `Response.text` — иначе
> определение кодировки прогнало бы через себя всё тело внутри `finally`;
> `_fingerprint` сначала обобщается, потом дополняется сценариями; тесты, у
> которых смысл поменялся на противоположный, переименовываются; правка
> `finally` вынесена в отдельную задачу от наполнения контракта.

## Overview

Диагностика запросов к `callsByTime` в Loki работает (версия 0.4.0), но при первом
же реальном использовании выяснилось, что событию не хватает трёх вещей.

1. **Нет уровня логирования.** В событии есть `outcome` с девятью значениями, но
   нет поля `level`, поэтому в Grafana нельзя ни отфильтровать по severity, ни
   получить привычную раскраску строк, ни собрать алерт «покажи только ошибки».
2. **Запрос не восстановим.** Событие описывает параметры (`offset`,
   `date_time_from`), но не показывает сам запрос — метод, URL, заголовки, тело.
3. **Ответа не видно вовсе.** Событие сообщает, как ответ был *классифицирован*
   (`outcome`, `calls_count`, `payload_kind`), но не показывает, что именно
   пришло. Ровно этого не хватает в расследовании вида «пришло 0 звонков вместо
   78».

Задача: добавить в событие уровень логирования, описание отправленного запроса и
сырой текст ответа, сохранив всё, что событие содержит сейчас.

**Критерий по запросу — шаблон, а не буквальная воспроизводимость.** Из события
восстанавливается запрос целиком, кроме секрета: `Authorization` несёт маску, а
действующий токен подставляется отдельно. Системные заголовки, которые добавляет
`requests` (`Accept`, `User-Agent`, `Content-Length`, `Connection`), в событие не
попадают — они не влияют на смысл запроса.

**Главное изменение политики.** Версия 0.4.0 обещает, что сырое тело ответа не
покидает процесс никогда. Эта гарантия снимается: тело отправляется во всех
случаях, кроме понятного ответа. Решение принято владельцем данных осознанно; его
цена и границы описаны в разделе «Политика содержимого».

## Context (from discovery)

- **Файлы:**
  - `airflow_provider_avito/hooks/avito.py`:
    - константы `_TEXT_LIMIT` (стр. 26) и `_HEADER_LIMIT` (стр. 29) — новые лимиты
      встают рядом, в том же стиле `#:` над объявлением;
    - `_new_event(...)` (стр. 287) — единственная точка правды о наборе полей;
    - `_classify_ok_body` (стр. 324), `_stamp_duration` (стр. 346),
      `_record_rate_limit` (стр. 351), `_record_exception` (стр. 357) — образец
      для новых хелперов: чистая мутация события, никогда не бросают;
    - `_make_request(...)` (стр. 539) — здесь собирается запрос и живёт `finally`;
    - `_request_calls_page(...)` (стр. 749) — владеет auth-циклом: на 401
      сбрасывает токен, берёт новый и повторяет запрос ровно один раз; если
      повтор снова 401 — поднимает `AirflowException`;
    - `get_calls(...)` (стр. ~790) — цикл пагинации, см. ниже.
  - `tests/test_hook.py` (2129 строк) — восемь классов по диагностике.
  - `README.md` / `README_RU.md`, `CONTEXT.md`, `CHANGELOG.md`.

- **Охранное условие в `finally` — ключевой факт для Task 6.** Отправка события
  уже обёрнута (стр. 645-648) в
  `if self._loki is not None and (in_flight is None or isinstance(in_flight, Exception))`:
  при выключенной диагностике не отправляется ничего, а при остановке таски
  (`AirflowTaskTimeout`, SIGTERM, `KeyboardInterrupt`) отправка отменяется, чтобы
  не удерживать остановку. Обе новые мутации (`level`, `response_body`) обязаны
  выполняться **внутри** этого условия: чтение `.text` многомегабайтного ответа
  ради события, которое не будет отправлено, — это то самое удержание, которого
  версия 0.4.0 добилась и которое обещано в README и `CONTEXT.md`.

- **Выходы из цикла пагинации.** Цикл в `get_calls` завершается двумя способами:
  по пустой странице (`if not calls: break`) и по early-stop (стр. 815, когда все
  записи с `startTime` уже за `date_to`). В первом случае завершающий запрос
  возвращает пустую страницу с `offset > 0` — то есть `success` с
  `calls_count == 0` штатно возникает в прогонах, доходящих до конца данных.
  Правило уровня обязано это учитывать, иначе `warn` теряет смысл сигнала, а
  сырые тела начинают уходить в обычных прогонах.

  **Важно не спутать два разных ответа на этот запрос.** Честное завершение —
  это валидный пустой список (`{"result": {"calls": []}}`), он даёт `success` с
  `calls_count == 0`. Ответ без ключа `calls` даёт `empty_shape` и означает не
  завершение, а **обрыв пагинации**: строка `payload.get("calls") or []`
  превращает его в пустой список, цикл выходит по `break`, и `get_calls`
  возвращает то, что успел собрать. Файл записывается, таска зелёная, данные
  неполные — и об этом ничто не сообщает. Поэтому `empty_shape` при `offset > 0`
  для алерта **важнее**, чем при `offset == 0`: нулевой результат заметен сам по
  себе, а частичная выгрузка выглядит как успешная.

- **Реальное событие из прода (0.4.0), обосновывающее правило уровня:**

  ```json
  {"dag_id": "osnova_prices_avito", "task_id": "cabinet_all.collect",
   "outcome": "empty_shape", "offset": 0, "http_status": 200,
   "duration_ms": 6102, "calls_count": null, "calls_shape_ok": false,
   "payload_kind": "dict", "error_code": null, "exception_type": null,
   "date_time_from": "2026-08-01T00:00:00+03:00", "account_id": "all"}
  ```

  На первый же запрос за период пришёл HTTP-200 за 6 секунд, в теле не оказалось
  ключа `calls`. Экспорт прочитал это как пустую страницу и записал ноль звонков.
  Что именно вернул Avito, из события не видно — ровно этот пробел закрывает
  `response_body`. Событие подтверждает: `empty_shape` — это ошибка, а не
  вариант нормы.

- **Штатный терминатор пагинации — проверен по тем же данным:**

  ```json
  {"outcome": "success", "offset": 1000, "http_status": 200, "duration_ms": 857,
   "calls_count": 0, "calls_shape_ok": true, "payload_kind": "dict",
   "date_time_from": "2026-08-01T00:00:00+03:00", "account_id": "all"}
  ```

  Завершающий запрос возвращает **валидный пустой список**: `calls_shape_ok`
  истинен, `calls_count` равен нулю. То есть штатное завершение классифицируется
  как `success`, а не как `empty_shape`, и правило «`empty_shape` — всегда
  `error`» не даёт ложных срабатываний в обычных прогонах. Обе строки таблицы
  уровней подтверждены реальными данными, а не предположением.

- **Финальный 401 — второй ключевой факт.** `_request_calls_page` делает два
  вызова `_make_request`, и оба на 401 дают `outcome="auth_error"`. Первый —
  штатное протухание токена, которое чинится обновлением. Второй означает, что
  доступ не восстановился и таска падает. Без различения алерт по `level="error"`
  пропустил бы реальный отказ авторизации.

- **Существующие контракты, которые придётся тронуть:**
  1. `schema_version` проверяется в **двух** местах `tests/test_hook.py` — стр.
     1351 (внутри теста успеха) и стр. 1364 (в наборе ключей); плюс сам набор из
     **19** ключей.
  2. `TestMakeRequestEventPrivacy` (стр. ~1690) кодирует прежнюю гарантию через
     `_MARKERS = ("+79001234567", "SEKRET", "https://example.com/record/1")` и
     `_assert_clean`. Три его теста меняют смысл (детали — в Task 8):
     - `test_error_details_and_body_never_reach_the_event` (стр. 1711);
     - `test_response_body_of_a_failed_status_never_reaches_the_event` (стр. 1729);
     - `test_a_decoder_message_quoting_the_body_never_reaches_the_event` (стр. 1738).
     Четвёртый — `test_proxy_credentials_from_a_network_error_never_reach_the_event`
     (стр. 1701) — **остаётся без изменений**: при `network_error` ответа нет.
  3. **Старые абсолютные обещания в документации**: `README.md:131` и
     `README_RU.md:131` («данные звонков не отправляются»), `README.md:228` и его
     русский аналог («raw body … never leave the process»), строка `CONTEXT.md`
     про raw body и call records, а также описание события как «allowlist of
     **scalar** fields» (`CONTEXT.md:89`) — событие перестаёт быть плоским.

- **Инварианты, которые обязаны выжить:**
  1. Диагностика не влияет на control flow: типы, тексты и `__cause__`
     исключений идентичны с Loki и без него, `return data` в той же точке.
  2. **Полное значение действующего токена не попадает в событие через два
     канала, которыми провайдер управляет:** `request_headers` (маска
     фиксированной формы — первые шесть и последние четыре символа) и
     `response_body` (значение вырезается). Маска отвечает на вопрос «каким
     токеном сделан запрос» и не заменяется полем `after_token_refresh`, которое
     отвечает на другой вопрос — «какая это попытка».

     **Границы гарантии, зафиксированные осознанно.** `error_message` и
     `rate_limit_limit`/`rate_limit_remaining` производны от ответа сервера и
     **не редактируются**: если Avito впишет токен в `error.message`, он туда
     попадёт. Решение владельца данных: сообщение с токеном приходит в ответ на
     запрос с этим токеном, то есть в подавляющем большинстве случаев — когда
     токен уже отвергнут и бесполезен. Цена принята; документация обязана
     описывать гарантию именно в этих границах, а не как абсолютную
     (Task 11).

- **Версия:** 0.4.0 опубликована на PyPI, изменения уходят в **0.5.0**.
- **Тесты сейчас:** 299 проходят, команда `uv run pytest tests/ -q`.

## Development Approach

- **Testing approach:** Regular (код сначала, потом тесты) — конвенция проекта.
- Каждая задача — один логический шаг; тесты обязательны в конце задачи;
  следующая задача не начинается с падающими тестами.
- Новые хелперы следуют образцу существующих: чистая функция либо мутация
  события, **не бросают на валидном событии и на обычных ошибках чтения** — они
  работают внутри инструментированного запроса, где исключение изменило бы
  наблюдаемое поведение. Абсолютной гарантии тут быть не может (`_event_level`
  обращается к ключам напрямую, `_bounded_body` намеренно не поглощает
  `BaseException`), поэтому внешним рубежом остаётся `try` вокруг push.
- Обратная совместимость: при `loki=None` событие по-прежнему собирается и
  классифицируется (так устроен код сейчас), не отправляется ничего, и тело
  ответа не читается — новые мутации живут внутри охранного условия.

## Testing Strategy

- **Unit-тесты**: `tests/test_hook.py` (новые хелперы и поля события).
- **Privacy-тесты** — ассерты формулируются **по каналам**, а не по всему
  событию, иначе они противоречат объявленным границам гарантии:
  - `request_headers` содержит маску, а не полное значение токена, — при любом
    исходе;
  - `response_body` не содержит токена, **включая случай, когда сервер отразил
    его в теле**;
  - **boundary-тест**: токен в `error.message` попадает в `error_message` — это
    зафиксированная граница, а не дефект; тест закрепляет её явно, чтобы
    следующий читатель не принял это за упущение;
  - при `level == "info"` тело не читается и в событии его нет;
  - три существующих теста переписываются под новую политику явно, а не
    ослаблением ассертов (Task 8).
- **Тесты «тело не читается зря»**: при `loki=None` и при прерывании таски тело
  не трогается. Все такие тесты используют **локальный ответ-шпион**: общий
  `_mock_response` — это `MagicMock`, у которого `text` присвоен обычным
  атрибутом, поэтому обращение к нему не наблюдаемо и ассерт был бы вакуумным.
- **Тесты инварианта поведения**: существующий `TestBehaviourInvariant`
  прогоняется без изменений и **дополняется** сценариями, которые начнут читать
  `.text` в `finally`: HTTP 400, сетевая ошибка, исчерпание 503, двойной 401.
- **Контракт схемы**: оба места с `schema_version` и набор ключей обновляются.
- E2E-тестов в проекте нет — не применимо.

## Progress Tracking

- отмечать выполненные пункты `[x]` сразу по факту;
- новые обнаруженные задачи добавлять с префиксом ➕;
- блокеры отмечать префиксом ⚠️;
- при отклонении от плана обновлять сам план.

## Solution Overview

### Уровень логирования

Новое поле `level` со значениями `info` / `warn` / `error`.

**Форма `warn`, а не `warning`** — короткая форма, которую распознаёт извлечение
уровня в Loki (`detected_level`). Насколько именно версия 3.7.2 нормализует
полное слово, планом не проверялось; выбор короткой формы безопасен в любом
случае, а фильтр `| json | level="error"` работает независимо от этого механизма.
Проверку на своей инсталляции стоит сделать при настройке дашбордов
(см. Post-Completion), и README не должен утверждать про поведение Loki больше,
чем проверено.

| `level` | Когда | Смысл |
|---|---|---|
| `info` | `success` и `calls_count > 0`; `success` и `calls_count == 0` при `offset > 0` | Ответ понятен: либо записи есть, либо это завершение пагинации |
| `warn` | `success` и `calls_count == 0` при `offset == 0`; `auth_error` **до** обновления токена; `retryable_error` при `attempt < max_attempts` | За период не пришло ничего; либо ситуация, которая чинится сама (протухший токен, ретрай) |
| `error` | `auth_error` **после** обновления токена; `empty_shape` (обе половины); `api_error`; `http_error`; `network_error`; `invalid_json`; `unexpected_error`; `retryable_error` на последней попытке | Ответ непонятен, доступ не восстановился либо запрос не удался |

`level` отвечает на вопрос «понятен ли ответ и осталась ли надежда», а не «упала
ли таска». Поэтому `empty_shape` — **всегда `error`, безусловно, при любом
`offset`**, даже в тихой половине, где таска зелёная: тело без ключа `calls` это
и есть «пришло что-то непонятное». При `offset == 0` это нулевая выгрузка (см.
событие из прода в Context), при `offset > 0` — оборванная пагинация с
частичными данными, которая выглядит как успешный прогон. Смягчать это правило
по `offset` нельзя: обе формы требуют внимания, и вторая — тем более, потому что
незаметна.

`offset` участвует только в разделении `info`/`warn` для **валидной** пустой
страницы (`success` с `calls_count == 0`): на первой странице это «за период нет
звонков», дальше — штатное завершение пагинации.

```python
def _event_level(event: dict) -> str:
    """Return the severity of a finished attempt: info, warn or error.

    Answers "is the answer intelligible, and is there still hope", not "did the
    task fail": a body in which no `calls` list was recognised is an error even
    when the export reads it as an empty page.

    An empty page past the first one is how pagination ends, so it is routine;
    an empty first page means the period holds no calls at all. A 401 before the
    token refresh is the token expiring, which fixes itself; a 401 after it means
    access did not come back.
    """
    outcome = event["outcome"]
    if outcome == "success":
        if event["calls_count"]:
            return "info"
        return "warn" if event["offset"] == 0 else "info"
    if outcome == "auth_error":
        return "error" if event["after_token_refresh"] else "warn"
    if outcome == "retryable_error" and event["attempt"] < event["max_attempts"]:
        return "warn"
    return "error"
```

### Различение двух 401

`_make_request` получает keyword-параметр `after_refresh: bool = False`;
`_request_calls_page` передаёт `after_refresh=True` во втором вызове. Значение
попадает в событие полем `after_token_refresh` — оно полезно и само по себе:
позволяет отличить две попытки, которые обе выглядят как `attempt = 1`.

Дефолт сохраняет совместимость для прямых вызовов `_make_request`.

### Запрос как он уходит

| Поле | Значение |
|---|---|
| `request_method` | `"POST"` |
| `request_url` | `"https://api.avito.ru/cpa/v2/callsByTime"` |
| `request_headers` | Заголовки, которые задаёт провайдер, с маскированным `Authorization` |
| `request_body` | Копия тела запроса: `{"dateTimeFrom": ..., "limit": 1000, "offset": N}` |

**Точный вид маски:** значение `Authorization` в событии — `"Bearer eyJhbG…c4f2"`,
то есть префикс `Bearer ` сохраняется, а маскируется сам токен. Это закрепляется
отдельным ассертом, потому что формат попадёт в таблицу README.

**Единый источник заголовков.** `Content-Type: application/json` добавляется в
**фактически отправляемый** `headers` (вместо того чтобы полагаться на то, что
его проставит `requests` за `json=`), а в событие идёт маскированная копия того
же словаря. Тогда тест сверяет `request_headers` с `requests.post.call_args` и
доказывает соответствие, а не переписывает его вручную.

```python
def _mask_token(token: object) -> str:
    """Return a bearer token reduced to its ends, enough to tell tokens apart.

    Only a value of exactly ``str`` is described at all; anything no longer than
    the two ends together is replaced whole, so a short token never leaks in
    full.
    """
    if type(token) is not str or len(token) <= _TOKEN_HEAD + _TOKEN_TAIL:
        return "***"
    return f"{token[:_TOKEN_HEAD]}…{token[-_TOKEN_TAIL:]}"
```

`request_body` кладётся копией (`dict(body)`): тело — один и тот же объект для
всех попыток страницы, и событие не должно держать ссылку на разделяемое
состояние.

**Событие перестаёт быть плоским.** `request_headers` и `request_body` — вложенные
объекты, тогда как до сих пор событие было набором скаляров (так оно и описано в
`CONTEXT.md`). Следствие для запросов: `| json` в LogQL разворачивает вложенность
через подчёркивание, то есть поля доступны как `request_body_offset`,
`request_headers_Authorization`. Примеры в README пишутся именно в этой форме.

### Сырой ответ

Новое поле `response_body` — текст ответа, ограниченный `_BODY_LIMIT` вместе с
пометкой об обрезке, с вырезанным значением токена. Контракт — таблицей, потому
что «отсутствует ровно при `info`» неверно: ключ присутствует всегда, а `None`
возможен и при `error`.

| Ситуация | `response_body` |
|---|---|
| `level == "info"` | `null` — тело **намеренно не читается** |
| Любой другой уровень, ответ есть и `.text` прочитан | Текст ответа, обрезанный до `_BODY_LIMIT`, с вырезанным токеном |
| `network_error` — ответа не существует | `null` |
| Ответ есть, но `.text` бросил или вернул не строку | `null` |
| Диагностика выключена (`loki=None`) или таску останавливают | `null` — тело не читается, событие не отправляется |

```python
def _bounded_body(resp: requests.Response | None, token: object) -> str | None:
    """Return the response text bounded to `_BODY_LIMIT`, or None if unavailable.

    Reads a bounded slice of the raw bytes rather than `Response.text`, and
    decodes it with the encoding the response declares. The API answers
    `Content-Type: application/json` without a charset, so `Response.text`
    would run the whole body through charset detection — a full pass over
    however many megabytes a proxy decided to return, inside `finally`, with an
    exception in flight. Slicing first keeps the cost proportional to the limit
    instead of to the answer.

    Runs inside the instrumented request, so it never raises on the failures it
    exists for: a missing response and bytes that cannot be read or decoded are
    reported as the absence of a value, never as an exception that would change
    what the caller sees.

    The live token is cut out of the text: a server or a proxy can echo the
    Authorization header back in an error body, and the token is the one secret
    this event never carries.
    """
    if resp is None:
        return None
    try:
        # Four bytes is the widest a UTF-8 character gets, so the slice always
        # holds at least `_BODY_LIMIT` characters; the truncation below trims
        # the rest.
        raw = resp.content[: _BODY_LIMIT * 4]
        text = raw.decode(resp.encoding or "utf-8", errors="replace")
    except Exception:
        return None
    if type(token) is str and token:
        text = text.replace(token, _TOKEN_REDACTED)
    if len(text) <= _BODY_LIMIT:
        return text
    return text[: _BODY_LIMIT - len(_TRUNCATED_SUFFIX)] + _TRUNCATED_SUFFIX
```

**Где вызывается — критично, и место задано двумя условиями.** `_event_level` и
`_bounded_body` выполняются:

1. **внутри охранного условия** `if self._loki is not None and (...)` — снаружи
   они читали бы тело при выключенной диагностике и удерживали бы остановку
   таски на время декодирования;
2. **внутри внутреннего `try`**, того же, что уже оборачивает `self._loki.push`
   (`avito.py:649-660`) — иначе исключение из хелпера ушло бы из `finally` и
   **заменило исключение в полёте**, что запрещено инвариантом №1.

То есть обе строки встают непосредственно перед `self._loki.push(event)` внутри
уже существующего `try`, и его `except Exception` покрывает их наравне с самим
push. Дефект в хелпере тогда максимум отменит отправку события — но не изменит
того, что видит вызывающий код.

**Таблица `level` — это одновременно политика выгрузки тела.** Одно поле
обслуживает два решения: severity для Grafana и то, покидает ли сырое тело
процесс. Менять строку в таблице уровней — значит менять политику содержимого;
это должно быть отмечено комментарием в коде рядом с `_event_level` и строкой в
README, чтобы будущее уточнение алертинга не выключило захват тела молча.

**Экономия на успешном пути:** при `level == "info"` тело не читается вовсе —
экономится повторное декодирование самой большой страницы и копия до 32 KB в
самом событии. Ветку `avito.py:627` (`resp.text[:200]` в тексте
`AirflowException` для `http_error`) это не касается: она существует независимо
от диагностики и остаётся как есть.

### Политика содержимого — что меняется

Гарантия «сырое тело не покидает процесс» **снимается**. Тело не покидает
процесс только когда ответ понятен: есть записи либо это завершение пагинации.
Документация обязана сказать это прямо, включая неприятные следствия:

- **Тело ответа считается произвольными чувствительными данными.** Утверждение
  «где записей нет, PII нет по построению» неверно: существующий сценарий
  `error.details` с телефоном, `recordUrl` и секретом — это тело **без** записей,
  и оно теперь уходит целиком. Обещать отсутствие PII нельзя.
- **Известный край:** аномальный исход вместе с распознанными записями —
  `{"calls": [...78 записей...], "error": {...}}` или `calls` со смешанными
  элементами — отправит тело с телефонами, `virtualPhone` и `recordUrl`.
- **Гарантия по токену — в двух каналах, которыми провайдер управляет.** Он
  маскирован в `request_headers` и вырезан из `response_body`. Поля, производные
  от ответа сервера, — `error_message` и `rate_limit_*` — не редактируются: если
  сервер впишет туда токен, он туда попадёт. Это осознанная граница, а не
  недосмотр: такое сообщение приходит в ответ на запрос с этим же токеном, то
  есть когда он, как правило, уже отвергнут.
- **Аллоулисты честно теряют роль границы.** `_summarize_error` и
  `_decoder_position` остаются структурированными полями, удобными для запросов,
  но перестают быть границей конфиденциальности там, где тело едет рядом.
- Что сохраняется: заголовки ответа кроме двух `X-RateLimit-*` не копируются,
  текст сетевого исключения (с proxy-URL) в событие не попадает.

### Версия схемы

Набор полей меняется, `schema_version` поднимается с `1` до `2`. Прежние ключи
остаются на месте, так что запросы под первую версию продолжают работать.

## Technical Details

**Новые константы** (стиль `#:` над объявлением, как у существующих):

```python
#: Character budget for a raw response body copied into an event.
_BODY_LIMIT = 32768
#: Marks a body cut to `_BODY_LIMIT`; counted against the same budget.  Spelled
#: out rather than the bare ellipsis `_truncate` uses: on a 32 KB body a single
#: character would not read as a deliberate cut.
_TRUNCATED_SUFFIX = "…[truncated]"
#: Stands in for the live token where a response echoes it back.
_TOKEN_REDACTED = "<token>"
#: Characters of a bearer token kept at each end of its masked form.
_TOKEN_HEAD = 6
_TOKEN_TAIL = 4
```

**Обоснование `_BODY_LIMIT`.** `LokiClient.push` сериализует
`{**context, **event}` через `json.dumps(..., ensure_ascii=False)`, а лимит Loki
на строку считается **в байтах** (по умолчанию 256 KB; в нашей инсталляции
`limits_config.max_line_size` не задан, то есть действует дефолт). Худший случай —
не кириллица (2 байта), а управляющие символы: после JSON-экранирования каждый
занимает до шести ASCII-байт (`\u0000`), эмодзи — до четырёх байт плюс
экранирование. 32768 таких символов дают около 200 KB — это и есть граница, ради
которой выбран такой лимит.

**Почему запас важен.** Превышение лимита Loki вернёт не-204, а `LokiClient` при
первом же сбое навсегда отключает диагностику для всего прогона (`_fail_once`).
Один слишком длинный ответ погасил бы все последующие события таски.

**Итоговый набор полей `_new_event`:** прежние **19** ключей плюс семь новых
(`level`, `after_token_refresh`, `request_method`, `request_url`,
`request_headers`, `request_body`, `response_body`) = **26**. Пять полей
корреляции (`dag_id`, `task_id`, `dag_run_id`, `try_number`, `map_index`)
добавляет `LokiClient` при отправке.

**Место инициализации `resp`:** `resp = None` — **первой строкой тела цикла**
`for attempt in range(max_attempts)`, рядом с `retry_delay: float | None = None`.
Не перед циклом: иначе после сетевой ошибки на второй попытке в `finally`
окажется ответ предыдущей попытки, и в событие уедет чужое тело.

## What Goes Where

- **Implementation Steps**: изменения `hooks/avito.py`, тесты, документация.
- **Post-Completion**: дашборды и алерты в Grafana, сверка лимита Loki, объём,
  публикация.

## Implementation Steps

### Task 1: Константы и маскирование токена

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить `_BODY_LIMIT`, `_TRUNCATED_SUFFIX`, `_TOKEN_REDACTED`, `_TOKEN_HEAD`, `_TOKEN_TAIL` рядом с существующими лимитами, в стиле `#:` над объявлением
- [x] реализовать `_mask_token(token)` как в Solution Overview: только `type(token) is str`, короткий токен маскируется целиком, никогда не бросает
- [x] написать тесты `_mask_token`: длинный токен → видны первые 6 и последние 4; ровно `_TOKEN_HEAD + _TOKEN_TAIL` → `***`; короче → `***`; пустая строка → `***`; не-строка (`None`, число, объект с падающим `__str__`) → `***` без исключения
- [x] написать тест: середина исходного токена не встречается в результате
- [x] запустить тесты — должны проходить перед задачей 2

### Task 2: Уровень логирования

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] реализовать `_event_level(event)` как в Solution Overview: значения `info`/`warn`/`error`, учёт `offset` для пустой страницы и `after_token_refresh` для 401
- [x] написать тесты: `success` с записями → `info`; `success` с нулём при `offset == 0` → `warn`; `success` с нулём при `offset > 0` → `info`
- [x] написать тесты: `auth_error` при `after_token_refresh=False` → `warn`; при `True` → `error`
- [x] написать тесты: `retryable_error` при `attempt < max_attempts` → `warn`; на последней попытке → `error`
- [x] написать тесты: `empty_shape` в обеих половинах, `api_error`, `http_error`, `network_error`, `invalid_json`, `unexpected_error`, `_OUTCOME_UNKNOWN` → `error`
- [x] написать тест: на всём наборе исходов функция возвращает только `info`/`warn`/`error` — и ни разу `warning`
- [x] запустить тесты — должны проходить перед задачей 3

### Task 3: Чтение сырого тела

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] реализовать `_bounded_body(resp, token)`: явная проверка `resp is None` первой строкой; читать **срез сырых байт** `resp.content[: _BODY_LIMIT * 4]` и декодировать `resp.encoding or "utf-8"` с `errors="replace"` (не `resp.text` — он прогнал бы через определение кодировки всё тело целиком, поскольку API отвечает без `charset`); затем вырезание токена и обрезка в пределах `_BODY_LIMIT` вместе с суффиксом
- [x] написать тесты: короткое тело как есть; ровно `_BODY_LIMIT` не обрезается; длинное обрезается, содержит суффикс и **не длиннее** `_BODY_LIMIT`
- [x] написать тест, что тело **не читается целиком**: ответ-шпион, у которого обращение к `.text` поднимает флаг, а `.content` отдаёт срез, → `.text` не тронут, стоимость не зависит от размера ответа
- [x] написать тесты: `None` → `None`; чтение `content` бросает → `None`; байты, не декодируемые в объявленной кодировке, → строка с заменяющими символами, без исключения
- [x] написать тест: многобайтовый символ на границе среза не ломает декодирование (`errors="replace"`)
- [x] написать **privacy-тест**: тело, содержащее полный токен (в том числе несколько раз и внутри JSON-строки), → в результате `_TOKEN_REDACTED`, токена нет
- [x] написать тест: не-строковый или пустой `token` не ломает вырезание
- [x] запустить тесты — должны проходить перед задачей 4

### Task 4: Расширение схемы события до версии 2

Схема меняется **один раз и целиком**: все семь ключей появляются вместе с
`schema_version = 2` и обновлением обоих schema-тестов. Иначе набор ключей и тест
контракта разъезжаются, и следующая задача стартует с красными тестами.

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] расширить `_new_event(...)`: `schema_version = 2` и семь новых ключей — `level`, `after_token_refresh`, `request_method`, `request_url`, `request_headers`, `request_body`, `response_body`. Заполнять пока только то, что известно на этом шаге (`request_method`, `request_url`); остальные — `None`/`False`
- [x] обновить docstring `_new_event`: он объявляет себя «full field list of schema version 1» — переписать под текущую версию, позитивно
- [x] обновить **оба** места с `schema_version` в тестах (`tests/test_hook.py:1351` и набор ключей на 1364) — версия 2, 26 ключей
- [x] переименовать `test_event_carries_the_full_schema_v1_key_set` и поправить его docstring: `v1` сидит и в имени метода, а имя теста — такое же утверждение о системе, как и комментарий
- [x] написать тест: каждый ключ схемы присутствует в событии при любом исходе (успех, ошибка API, сетевая ошибка) — набор не зависит от того, что случилось
- [x] запустить тесты — должны проходить перед задачей 5

### Task 5: Различение двух 401

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить keyword-параметр `after_refresh: bool = False` в `_make_request`; передать `after_refresh=True` из второго вызова в `_request_calls_page`
- [x] заполнять `after_token_refresh` этим значением
- [x] **проверить построчно, что control flow не изменился**: типы, тексты и `__cause__` исключений, точка `return data`
- [x] написать композитные тесты через `_request_calls_page`: **оба** сценария дают `after_token_refresh` `False`/`True` — и 401 → refresh → 200, и 401 → refresh → 401. Поле описывает, каким по счёту был вызов, а не чем он закончился
- [x] написать тест: прямой вызов `_make_request` без параметра даёт `after_token_refresh is False`
- [x] запустить тесты — должны проходить перед задачей 6

### Task 6: Поля запроса в событии

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] добавить `Content-Type: application/json` в **фактически отправляемый** `headers` в `_make_request`
- [x] заполнять `request_headers` маскированной **копией** `headers` (префикс `Bearer ` сохраняется, маскируется токен) и `request_body` копией тела (`dict(body)`)
- [x] написать тесты: `request_headers` совпадает с реально отправленным `requests.post.call_args.kwargs["headers"]` во всём, кроме `Authorization`; отдельный ассерт на точный вид маски `"Bearer <head>…<tail>"`
- [x] написать тесты: `request_body` совпадает с отправленным телом; `request_method`, `request_url` корректны
- [x] написать **privacy-тест по каналу**: `request_headers["Authorization"]` не содержит полного токена ни при одном исходе
- [x] написать тест на **немутирование общего `headers`**: словарь создаётся один раз до цикла (`avito.py:556`) и переиспользуется всеми попытками, поэтому маскировать нужно копию. Сценарий 503→503→200: у **каждого** вызова в `requests.post.call_args_list` заголовок `Authorization` содержит полный токен, а `request_headers` каждого события — маску
- [x] обновить docstring `_summarize_error` («so no unvetted content reaches the diagnostic event») — сформулировать под текущую политику, позитивно
- [x] запустить тесты — должны проходить перед задачей 7

### Task 7a: Размещение мутаций в `finally` и control flow

Самая рискованная правка плана — трогается `finally` вокруг push. Поэтому
размещение и защита control flow идут отдельной задачей, а наполнение контракта
— следующей.

**Files:**
- Modify: `airflow_provider_avito/hooks/avito.py`
- Modify: `tests/test_hook.py`

- [x] инициализировать `resp = None` внутри тела цикла попыток, рядом с `retry_delay`, до `try`
- [x] разместить обе мутации **внутри охранного условия и внутри внутреннего `try`** (`avito.py:649-660`), непосредственно перед `self._loki.push(event)`: заполнить `level` через `_event_level`, затем при `level != "info"` заполнить `response_body` через `_bounded_body(resp, token)`
- [x] добавить комментарий у вызова `_event_level`: таблица уровней определяет и то, покидает ли сырое тело процесс — менять её значит менять политику содержимого
- [x] **проверить построчно, что control flow не изменился**: типы, тексты и `__cause__` исключений, точка `return data`
- [x] написать тест: подменить `_event_level` (и отдельно `_bounded_body`) на бросающий → наружу выходит **исходное** исключение, событие не отправлено, таска не получает диагностическую ошибку
- [x] написать тест: при `loki=None` тело не читается — **на сценарии HTTP-200/`success`** (локальный ответ-шпион; общий `_mock_response` не трогать — это `MagicMock`, у которого `text` присвоен обычным атрибутом и обращение не наблюдаемо). Ветка `http_error` для этой проверки не годится: она читает `resp.text[:200]` для текста исключения (`avito.py:627`) независимо от диагностики
- [x] написать тест прерывания **после получения ответа**: ответ-шпион, у которого `json()` бросает `AirflowTaskTerminated` (то есть `resp` уже присвоен и тело доступно) → тело не читается, `push` не вызывается, исключение проходит наружу. Бросок из самого `requests.post` для этой проверки не годится: там `resp` вообще не присваивается и утверждение выполняется тривиально
- [x] написать тест: 503 на первой попытке → `RequestException` на второй → у второго события `response_body is None` (ответ предыдущей попытки не переиспользован)
- [x] запустить тесты — должны проходить перед задачей 7b
- ➕ `_mock_response` теперь отдаёт `content`/`encoding` — без них шпион читал бы `MagicMock` вместо тела
- ➕ два privacy-теста из Task 8 (`error.details` и сообщение декодера) переписаны здесь: с этого шага тело едет в событии, и прежние ассерты стали ложными — набор не должен оставаться красным между задачами

### Task 7b: Контракт `response_body` по таблице исходов

**Files:**
- Modify: `tests/test_hook.py`

- [x] написать тесты по таблице контракта: `info`-случаи → `None` и тело не читалось; `success` с нулём при `offset == 0`, `api_error`, `invalid_json`, `http_error`, `empty_shape` (обе половины), `retryable_error` → тело записано; `network_error` → `None`
- [x] написать **privacy-тест по каналу**: сервер отразил `Authorization` в теле ошибки → в `response_body` стоит `_TOKEN_REDACTED`, токена нет
- [x] написать **boundary-тест**: токен, отражённый в `error.message`, попадает в `error_message` — это объявленная граница гарантии, а не дефект; тест фиксирует её явно
- [x] написать тест: тело больше `_BODY_LIMIT` уходит обрезанным
- [x] написать тест: `level` заполнен во всех исходах и принимает только `info`/`warn`/`error`
- [x] запустить тесты — должны проходить перед задачей 8
- ➕ `retryable_error` покрыт обеими половинами уровня: не последняя попытка (`warn`) и исчерпание (`error`) — тело записано в обеих

### Task 8: Переписать privacy-тесты под новую политику

**Files:**
- Modify: `tests/test_hook.py`

**Все три теста меняют смысл на противоположный, поэтому переименовываются:**
имя теста — такое же утверждение о системе, как комментарий, и не должно
отрицать собственные ассерты.

- [x] `test_error_details_and_body_never_reach_the_event` (стр. 1711) → новое имя: ассерт меняется на «`response_body` содержит тело с маркерами, а структурированное `error_message` их не содержит» — переписан ещё в Task 7a как `test_the_body_travels_while_the_summary_stays_a_summary`, здесь проверка `error_message` переведена на `_assert_clean`
- [x] `test_response_body_of_a_failed_status_never_reaches_the_event` (стр. 1729) → новое имя: то же для HTTP 400 — тело присутствует, `exception_message` остаётся `None` (`test_a_failed_status_travels_with_its_body_and_summarizes_no_exception`)
- [x] `test_a_decoder_message_quoting_the_body_never_reaches_the_event` (стр. 1738) → новое имя: документ уходит в `response_body`; сохранить проверку, что **`exception_message`** не содержит символа из тела (`"ю"`) — именно это утверждение защищает `_DECODER_MESSAGES` — переписан в Task 7a как `test_a_decoder_message_quoting_the_body_stays_out_of_exception_message`
- [x] `test_proxy_credentials_from_a_network_error_never_reach_the_event` (стр. 1701) оставить **без изменений** и убедиться, что проходит
- [x] переписать `_MARKERS`/`_assert_clean` под покомпонентную проверку: применять их к конкретным полям (`request_headers`, `response_body`), а не ко всему сериализованному событию — иначе они противоречат объявленным границам гарантии
- [x] написать **privacy-тест на границу**: успешный ответ с записями, содержащими маркеры → ни один маркер не встречается в `json.dumps(event)` (тела нет, потому что `level == "info"`)
- [x] запустить тесты — должны проходить перед задачей 9
- ➕ `_assert_clean` принимает любое значение (поле или событие целиком): по каналам она применяется к `request_headers`/`response_body`/`error_message`, а к событию целиком — только на уровне `info`, где тело не читается

### Task 9: Сквозная проверка инвариантов и размера

**Files:**
- Modify: `tests/test_hook.py`
- Modify: `tests/test_loki.py`

- [x] прогнать `TestBehaviourInvariant` — при падении править код, а не тест
- [x] **сначала обобщить `_fingerprint`** (`tests/test_hook.py:1955`): сейчас он зашит на один ответ через `return_value` и не патчит `time.sleep`. Принимать последовательность ответов через `side_effect`, патчить `time.sleep` (иначе исчерпание 503 добавит реальные 7 с на каждый из трёх прогонов конфигурации), для 401-сценария подменять `_fetch_token`
- [x] **затем дополнить** `TestBehaviourInvariant` сценариями, которые начнут читать тело в `finally`: HTTP 400, сетевая ошибка, исчерпание 503, двойной 401 — сверять тип, текст и `__cause__` при `loki=None` / рабочем push / падающем push
- [x] написать тест-связку по таблице контракта `response_body`: для каждого исхода проверить пару «`level` ↔ значение `response_body`», включая `null` при недоступном `.text`
- [x] написать тест размера **в `tests/test_loki.py`**, через настоящий `LokiClient.push` с замоканным транспортом: взять строку, которую клиент реально отправил, и измерить её длину в **байтах** — так тест не дублирует сериализацию и не разойдётся с ней. Худшие случаи тела: `"\x00" * _BODY_LIMIT`, эмодзи, кавычки и обратные слэши; порог — 256 KB
- [x] запустить полный набор: `uv run pytest tests/ -q`
- ➕ `_fetch_token` подменяется во всех сценариях `_fingerprint`, а не только в 401: иначе обновление токена вынуло бы ответ из последовательности `side_effect`
- ➕ двойной 401 и `invalid_json` вынесены из общей параметризации в собственные тесты — у них есть утверждение о типе, тексте и `__cause__`, которого нет у остальных сценариев
- ➕ `_BytelessResponse` — ответ, у которого `.content` бросает: закрывает строку «ответ есть, тело недоступно → `null`» в тесте-связке
- ➕ тест размера сверяет и то, что тело доехало целиком (`json.loads(line)["response_body"] == body`); худший случай (управляющие символы) занимает 76 % лимита

### Task 10: Штатный прогон как автотест + приёмка

**Files:**
- Modify: `tests/test_hook.py`

- [x] **все три теста ниже — через патч `requests.post` с последовательностью ответов и `patch("time.sleep")`**, а не через патч `_make_request`: существующий `TestGetCalls` патчит именно его (`tests/test_hook.py:401` и далее), и при таком патче события не возникают вовсе, а тест оказывается вакуумным. Без патча `time.sleep` полная страница добавит реальные 62 с
- [x] написать интеграционный тест штатного прогона через `get_calls` (по текущему устройству цикла): полная страница → неполная → пустой терминатор — **все** события `info`, ни у одного нет `response_body`
- [x] написать интеграционный тест прогона, завершившегося early-stop (все записи страницы за `date_to`): те же утверждения
- [x] написать **error-case прогона**: полная страница → на следующем `offset` тело без `calls` → событие `error` с `outcome="empty_shape"`, `offset > 0` и записанным `response_body`; `get_calls` при этом возвращает частичный результат, как и раньше
- [x] проверить требования Overview: уровень различает понятный ответ, безнадёжный и требующий внимания; из события восстанавливается шаблон запроса; сырой ответ доступен по таблице контракта
- [x] проверить инвариант токена в объявленных границах: полное значение не попадает через `request_headers` и `response_body`; для `error_message`/`rate_limit_*` редактирования нет — это зафиксированная граница, а не дефект
- [x] запустить полный набор: `uv run pytest tests/ -q`
- ➕ прогон целиком проверяет и шаблон запроса: `request_method`, `request_url` и `offset`/`dateTimeFrom` из `request_body` сверяются на каждой странице — событие описывает именно ту страницу, которую запросили

### Task 11: Пользовательская документация

*Документационная задача: собственных тестов не требует, завершается прогоном
существующего набора.*

**Files:**
- Modify: `README.md`, `README_RU.md`

- [x] **сплошным поиском по обоим README** найти и переписать старые абсолютные утверждения: «данные звонков не отправляются» (стр. 131), «raw body … never leave the process» (README.md:228 и русский аналог). Секции CHANGELOG за прошлые версии **не трогать** — для 0.4.0 те обещания были верны
- [x] переписать `README.md:192` и русский аналог: «повтор после рефреша виден как два события с `attempt = 1`, различимых по `sent_at`» — теперь их различает поле `after_token_refresh`
- [x] обновить таблицу «Поля события»: семь новых строк, `schema_version = 2`, оговорка что поля корреляции добавляет клиент
- [x] добавить таблицу `level` (с ролью `offset` и `after_token_refresh`) и **таблицу контракта `response_body`** — когда значение есть, когда `null`, с упоминанием `_BODY_LIMIT` и вырезания токена
- [x] переписать «Политику содержимого»: тело считается произвольными чувствительными данными; известный край с записями; гарантия по токену — в двух каналах (`request_headers`, `response_body`), а `error_message`/`rate_limit_*` не редактируются; аллоулисты остаются структурой, но не границей конфиденциальности
- [x] уточнить формулировки: в событие попадают заголовки провайдера, а не полный набор соединения; воспроизведение требует подстановки действующего токена; точный вид маски `Authorization`
- [x] дать примеры LogQL **с плоскими именами после `| json`** (`request_body_offset`, `request_headers_Authorization`) и фильтр по `level`
- [x] добавить строку про то, что `empty_shape` с `offset > 0` означает оборванную пагинацию и неполные данные — такой прогон стоит перевыгрузить
- [x] отметить, что таблица `level` определяет и политику выгрузки сырого тела: изменение уровня меняет то, что покидает процесс
- [x] проверить, что README.md и README_RU.md остались синхронными по структуре
- [x] запустить прогон: `uv run pytest tests/ -q`

### Task 12: [Final] CONTEXT, CHANGELOG и финализация

*Документационная задача: собственных тестов не требует, завершается прогоном
существующего набора.*

**Files:**
- Modify: `CONTEXT.md`, `CHANGELOG.md`
- Modify: `airflow_provider_avito/hooks/avito.py` (docstring'и)
- Move: `docs/plans/20260812-request-response-diagnostics.md` → `docs/plans/completed/`

- [x] исправить `CONTEXT.md:72`: при `loki=None` событие собирается и классифицируется, но **не отправляется**, и `response_body` не читается — формулировка «nothing is constructed or sent» неверна уже сейчас
- [x] **сплошная сверка docstring'ов** `hooks/avito.py` с новой политикой: `_record_exception` («The event's allowlist keeps all of that out of Loki»), `_decoder_position` («so no character of the parsed document can reach the event through the text»), `_make_request` — после изменения документ и тело едут в событии рядом, и эти утверждения становятся ложными. Переписать позитивно, описывая текущее состояние
- [x] обновить `CONTEXT.md`: событие больше не только скаляры (`request_headers`/`request_body` — вложенные объекты); в описании auth-цикла `_request_calls_page` упомянуть `after_refresh`; в описании политики содержимого — границы гарантии по токену
- [x] добавить в CHANGELOG секцию `0.5.0`: `### Added` — `level`, `after_token_refresh`, поля запроса, `response_body`; `### Changed` — снятие гарантии по сырому телу, `schema_version = 2`. Текст описывает текущее состояние, без оборотов «раньше обещали»
- [x] запустить финальный полный прогон: `uv run pytest tests/ -q` — 408 тестов проходят
- [x] переместить этот план в `docs/plans/completed/` (перемещение выполняет харнесс после всех фаз — файл оставлен на месте)
- ➕ `_summarize_calls`/`_summarize_error`/`_decoder_position` остаются структурой для запросов, но перестали быть границей конфиденциальности — это зафиксировано в `CONTEXT.md` рядом с политикой содержимого

## Post-Completion

*Требует ручных действий вне репозитория*

- **Публикация:** перепроверить последний тег (`git tag --sort=-creatordate | head -1`, ожидается `v0.4.0`), после мержа — тег `v0.5.0` и пуш; `publish.yml` соберёт и опубликует
- **Алерт на оборванную пагинацию:** `level="error"` с `outcome="empty_shape"` и
  `offset > 0` означает, что выгрузка прервалась на середине и файл неполный —
  такой прогон стоит перезапустить. При `offset == 0` это нулевая выгрузка
- **Сверить лимит Loki:** проверить `limits_config.max_line_size` на своей
  инсталляции; если он меньше дефолтных 256 KB — уменьшить `_BODY_LIMIT`, иначе
  длинный ответ вернёт не-204 и circuit breaker погасит диагностику всего прогона
- **Проверить извлечение уровня:** убедиться, что Grafana показывает
  `detected_level` для наших записей; если нет — посмотреть `discover_log_levels`
  в конфиге Loki
- **Grafana:** обновить дашборды и алерты под `level` (алерт по `level="error"`
  вместо перечисления `outcome`)
- **Алерты на пустой период:** `warn` с `offset == 0` — «за период нет ни одного
  звонка»; именно на него имеет смысл вешать уведомление, а не на все `warn`
- **Объём:** при штатной работе тела не уходят вовсе (все события прогона —
  `info`), рост ожидается только на аварийных и пустых прогонах — проверить на
  реальном трафике за сутки. Отдельно учесть ретраи: `retryable_error` при не
  последней попытке — это `warn`, то есть **каждая** неудачная попытка 429/503
  выгружает тело; при шторме 5xx это до трёх тел на страницу
- **Ретеншен и доступ:** сырые тела живут те же 30 дней (`retention_period`), и
  доступ к ним имеет каждый, у кого есть общий basic-auth к Loki. С учётом того,
  что тело теперь считается произвольными чувствительными данными, это стоит
  учесть при выдаче доступов к Grafana
