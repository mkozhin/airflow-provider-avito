# Domain & Architecture Context — airflow-provider-avito

## Domain concepts

| Term | Definition |
|---|---|
| **Call** (звонок) | A single CPA phone call record returned by the Avito `callsByTime` API. Canonical representation: 18-field dict produced by `AvitoHook._map_record`. First field is `account_id` — the cabinet's business id (the `account_id` selector in the multi-account form, or the connection's `login` in the single-account form), the provenance of the record. May be `None` in the single form when `login` is empty. |
| **Account / Cabinet** (кабинет) | An Avito advertiser account identified by a sanitised string id. Public identity only — no secrets. Represented by `Account(id)`. |
| **connection.extra** | JSON stored in the Airflow connection's *Extra* field. Two valid shapes: *single-form* (top-level `client_id` / `client_secret`) and *multi-form* (`accounts: [{id, client_id, client_secret}, ...]`). |
| **single-form** | `connection.extra` with top-level `client_id` / `client_secret` and no `accounts` key. Used when a single Avito account is sufficient. |
| **multi-form** | `connection.extra` with an `accounts` array. Each entry must have `id`; `client_id` / `client_secret` are required for actual API calls. |

## API specification

`swagger.json` in the repository root is the OpenAPI 3.0.0 document for the Avito
CPA API (`CPA Авито`, version 1, server `https://api.avito.ru/`), exported from
Avito's API catalogue. It is the source of truth for what the API promises. The
provider calls exactly one of its eleven operations: `POST /cpa/v2/callsByTime`.

Three things it settles that the code depends on:

- **Rate limit.** The operation's description states one request a minute. The
  document declares no `Retry-After` and no reset time — the 429 response it
  describes is `{"error": {"code": 429}}` and nothing else — so a wait after a
  refusal cannot be computed from the answer; the declared rate is the only
  thing to derive it from. `_RATE_LIMIT_DELAY` in `hooks/avito.py` is that
  derivation: the minute plus two seconds of margin, spent after a 429, after a
  retryable error code inside an HTTP-200 body — a 200 means the request reached
  the backend and spent the quota — and after a full page. The request that follows a short page — the one confirming
  pagination is over — is issued without it. The `X-RateLimit-*` headers name the
  limit and the remainder, never the reset, so they stay diagnostic fields of the
  event.
- **Request shape.** `dateTimeFrom` and `limit` are required; `limit` declares no
  maximum, so the page size the provider sends is its own choice. There is no
  `dateTimeTo` parameter, which is why the end of the period is applied where the
  records are read rather than where they are requested. `offset` defaults to 0
  and carries a note that advancing `dateTimeFrom` by the previous page's highest
  `startTime` performs better.
- **Scope of the promise.** Only 200 and 429 are described for this operation, so
  the 401 and 5xx handling in `_make_request` is this provider's own convention.
  The declared answer is `{calls, error}` at the top level while the API sends
  `{result: {calls, error}}` in practice, which is why `get_calls` unwraps both.
  `error` lives in the same two wrappers as `calls`, and the wrapped one is what
  arrives in practice; a third shape the document describes for other operations,
  `OpenApiErrorOld` (`{result: {code, message}}`), is read as well. The three
  together are the whole list `_find_error` knows.

## Key seams (architectural boundaries)

### `parse_connection(extra: dict) -> AvitoConnectionConfig`
Module-level function in `hooks/avito.py`. Single point of knowledge about
`connection.extra` format. Best-effort (never raises): skips malformed entries,
sanitises account ids, deduplicates. Produces:
- `AvitoConnectionConfig.accounts` — list of `AccountCredentials` (multi-form entries)
- `AvitoConnectionConfig.single` — `AccountCredentials | None` (top-level single-form)

Callers own policy (raising vs. returning empty).

### `AccountCredentials` (internal)
Dataclass holding `id | None`, `client_id | None`, `client_secret | None`.
`id` is sanitised on creation. `id=None` exclusively for `single`.
Not returned to external callers as a whole. Note the confidentiality boundary:
neither `client_id` nor `client_secret` leaves the hook — both are used only for
OAuth2 authentication. The record's `account_id` column is **not** sourced from
`client_id`; it comes from the `account_id` selector (multi-form) or the
connection's `login` (single-form). (`_redact` masks both `client_id` and
`client_secret` in **log** messages — logs and output data are separate channels.)

### `Account` (public)
Dataclass holding sanitised `id: str` only. Returned by `get_accounts`, used
as keys in DAG/operator logic. No secrets.

## Id sanitisation rule
`re.sub(r"[^\w-]", "_", raw_id)` — any character outside `[A-Za-z0-9_-]` is
replaced with `_`. Applied in both `Account.__post_init__` and
`AccountCredentials.__post_init__`. Matching in `_get_credentials` is always
sanitised-to-sanitised.

### `_find_error(data: object) -> object | None`
Module-level function in `hooks/avito.py`. Single point of knowledge about where
a refusal hides in an answer: the wrapped `{result: {error}}`, the flat `{error}`
and `OpenApiErrorOld`'s `{result: {code, message}}`, which needs both keys, a
truthy `code` and an absent `calls` so that `{"result": {}}` stays a body without
a page rather than an error without a code. Never raises — a body that refuses to
be read carries no error anyone can name, and that is `None`.

The same three shapes are read on a non-200 answer: the 401 branch and the
`http_error` one stamp `error_code`/`error_message` onto the event, so one
refusal reads the same in the event and in the line the attempt logs, which is
worded from those two keys. The `http_error` branch words its exception from
them as well. The 401 one raises `_AvitoAuthError` with the fixed text `Avito API
returned 401 Unauthorized`: that exception is caught one frame up and answered
with a token refresh, so its text is a marker for `_request_calls_page`, not a
report for a human. A 429 or a 5xx is told by its status alone — its body is
never parsed, and the pair stays `null`.

The code that comes with the error decides the fate of the attempt, and three
sets divide the codes between them. One `code` field carries two vocabularies —
`CpaError`'s business codes and the HTTP-shaped ones of the other schemas — and
each set holds both spellings of the same meaning:

| Set | Codes | What `_make_request` does |
|---|---|---|
| `_AUTH_ERROR_CODES` | `1002`, `401` | raises `_AvitoAuthError`, so the answer takes the same path as HTTP 401: refresh the token, repeat once |
| `_FATAL_ERROR_CODES` | `1000`, `1001`, `1004`, `400`, `404` | raises `AirflowException` where it is read — the server refuses the request itself, and a repeat brings back the same answer |
| everything else | `1003`, `429`, `500`, an unnamed code, no code at all | waits out the rate-limit window and repeats while attempts remain; raises on the last one |

An unknown code is transient by default: the price of guessing wrong is lost
minutes, not lost data. `429` and `500` stay retryable for the same reason they
are retryable as statuses — in a body they say the same thing. The pause is
`_RATE_LIMIT_DELAY` rather than a rung of `_BACKOFF_DELAYS`, because an HTTP 200
means the request reached the backend and spent the quota.

Only a body whose `calls` is a list of dicts — the empty list of a period without
calls included — is returned to `get_calls`. Every other one ends the attempt
with an `AirflowException` naming the `payload_kind` that describes it, so a zero
the provider could not read is never handed on as a zero the API reported.

### `_log_attempt(event: dict, retry_delay: float | None) -> None`
Module-level function in `hooks/avito.py`. The task log as an output channel, and
the single place a page's chronicle is worded. The convention it fixes:

- One line per attempt that did not bring a page back, and only for those — the
  closed list is `retryable_error`, `api_error`, `auth_error`, `http_error`,
  `empty_shape`, `unexpected_error`, `invalid_json`, `network_error`; `success`
  is the one outcome with nothing to explain, and `get_calls` counts it at the
  end.
- The final attempt is in the log too: the one after which the task fails is the
  one whose reason is wanted most. It differs by what it lacks — `Retrying in N s`
  appears only where a pause really follows, so a reader and a test tell an
  intermediate attempt from a final one by the same word.
- Parsed fields only, assembled by `_attempt_reason`: the HTTP status, the code
  with its reading, the server's `message` bounded to `_TEXT_LIMIT`, the label
  and count naming what the body held instead of a page, the position a JSON
  document broke at, the type of a network failure. The raw answer belongs to
  the other channel.
- Written inside the `finally` guard, so a defect in the wording costs the line
  and the event, never the exception in flight.

`get_calls` writes the one other line the same reasoning calls for: the pause
between two full pages, announced before it is spent.

### `AvitoHook._request_calls_page(offset, datetime_from) -> dict`
Private method that owns the full **auth-lifecycle** for one callsByTime page:
- Lazily caches `_credentials` — `_get_credentials` is called at most once per
  hook instance regardless of page count.
- Caches the OAuth token via `_get_token`.
- On a refused authorization (`_AvitoAuthError`) — HTTP 401, or a code from
  `_AUTH_ERROR_CODES` inside an HTTP-200 body: resets `self._token`, fetches a
  fresh token, retries exactly once with `after_refresh=True`. A second refusal →
  `AirflowException` whose text names no transport status, since the refusal
  reaches it from both answers; the status and the code are in the event and in
  the line the attempt itself logs.

The retry follows the refresh immediately, without a pause. The quota may well
have been spent, and the `429` that says so carries a pause of its own — which is
cheaper than holding every refresh for a minute that may buy nothing.

`after_refresh` is the one thing the auth cycle tells the diagnostic event: each
call keeps its own retry count and a refusal can land on any attempt of either,
so the flag is what keeps them apart in Loki and what makes the second refusal an
`error` while the first stays a `warn`. It describes
which of the two calls this is, not how it ended — a refresh that worked and one
that did not both carry `true` in the second event.

`get_calls` delegates all auth concerns here; its loop is pure pagination.

Only the start of the period reaches the API: the request body carries
`dateTimeFrom`, and `date_to` is `get_calls`'s own — it keeps a record when the
record's date falls in the range and breaks out early once a page holds nothing
but records past the end. So the event's `calls_count` is the size of the page
the API returned, upstream of that narrowing, and a run that collects nothing
while `calls_count > 0` is the period being empty while later days are not. The
count of records the export kept exists only in the task log: an event describes
one HTTP attempt, and the narrowing spans all of them. This is also why `warn`
at `offset = 0` means the API answered with an empty page rather than "the
export came out empty".

### `CALL_FIELDS: tuple[str, ...]`
Module-level constant in `hooks/avito.py`. Canonical ordered tuple of the 18
call-record field names (`account_id` first). Single source of truth shared across:
- `AvitoHook._map_record` — keys of the returned dict follow this order.
- `AvitoCallsOperator._CSV_FIELDS` — derived as `list(CALL_FIELDS)` so CSV
  column order matches exactly.

### `LokiClient.push(event: dict) -> None`
`hooks/loki.py`. The only exit through which diagnostic events leave the
process. Best-effort by design: **every diagnostics failure is absorbed**, the
whole body sitting in one `try/except Exception`, because `_make_request` calls
it from a `finally` block where a raise would replace the exception in flight.
Only the response status is read — the push is issued with `stream=True` and
closed, so a large or slow body is dropped at the socket. The first failure of any
kind — unusable connection, misconfigured credentials, network error, unexpected
status — logs a single WARNING and disables the client for its lifetime
(circuit breaker), so an unreachable Loki costs one timeout per task rather than
one per HTTP attempt. Injected into `AvitoHook` as `loki=`; `None` means the
diagnostics are off: the event is still assembled and classified along the
request path, but nothing leaves the process. The two fields that cost something
to fill — `level` and `response_body` — are filled inside the guard that
precedes the push, so with `loki=None`, and equally once `enabled` has gone
false, the raw answer is never decoded for an event that has nowhere to go.
What that saves is the decode and the bounded copy, not the transfer: `requests`
holds the whole answer in memory before `_make_request` sees it, and every branch
that tells a refusal in parsed terms — the HTTP-200 one, the 401 one and the
`http_error` one — parses the answer through `_find_error` either way.

Interruptions of the task itself are outside that guard and travel on:
`KeyboardInterrupt`, `SystemExit`, `AirflowTaskTimeout` and
`AirflowTaskTerminated` derive from `BaseException`, so neither `push` nor the
`finally` block in `_make_request` catches them. They mean the task is being
stopped rather than that Loki failed, and the alarm and the signal fire once —
absorbing one would keep the task alive past the moment it must die. For the
same reason the `finally` block checks `sys.exc_info()` and skips the push
entirely when an interruption is on its way out: sending would hold the stop for
the length of a push, so the attempt a stop cut short is left unreported.

Not thread-safe, deliberately — the same model as the rest of `AvitoHook`'s
state (`_token`, `_credentials`). One operator run constructs one client and
pushes through it sequentially: every page of the pagination and both sides of a
401 refresh share that instance.

The event is a fixed key set assembled in `_make_request` (`hooks/avito.py`),
its schema version currently `2`. Most of it is scalars, bounded by `_truncate` /
`_bounded_header` and classified by `_summarize_calls` / `_summarize_error`; two
keys hold nested objects — `request_headers` and `request_body`, the request as
it went out — which `| json` in LogQL flattens with an underscore
(`request_body_offset`, `request_headers_Authorization`).

Classifying a body steers control flow. `_summarize_calls`'s shape
answer decides whether the export may go on reading, and `_summarize_error`'s
code decides the fate of the attempt — neither helper raises, and neither depends
on Loki, but both answers steer control flow. The values steering it are the ones
the helpers returned, never `event["calls_shape_ok"]` or `event["error_code"]`
read back: the event gets a copy, so that editing the set of diagnostic fields
does not edit what the provider does.

`_event_level` decides the event's `level` and, by the same table, its content
policy: an intelligible answer (records on the page, or the empty page that ends
pagination) stays `info` and its body is never read, while every other level
sends `response_body` — the answer as it came, bounded to `_BODY_LIMIT` by
`_bounded_body`. Moving a row between levels changes what leaves the process, not
only how Grafana colours it. An error in an HTTP-200 body is read the way a
retryable status is, with the code as the second question: an attempt left and a
code outside `_FATAL_ERROR_CODES` still has a repeat ahead of it and stays
`warn`, while a fatal code has nothing ahead of it at any attempt. Treat a body
that travels as arbitrary sensitive
data: the `error.details` shape carries phone numbers and recording URLs, and an
anomalous answer that still holds recognised records sends those records too.

The bearer token is the one secret the event keeps out, and in the two channels
the provider owns: `_mask_token` reduces it to `Bearer <head>…<tail>` in
`request_headers`, and `_bounded_body` replaces it with `<token>` wherever the
answer echoed it — dropping the body whole when the answer spells the token out
in an encoding it never named, where that search cannot reach it. Fields derived
from the server's own words — `error_message`
and `rate_limit_*` — are bounded but not redacted: a token the API writes into
`error.message` reaches the event. That is a deliberate boundary — such a message
answers a request made with that same token, which by then has usually been
rejected. The boundary covers the task log by the same reasoning: the line an
unsuccessful attempt logs and the text of the exception that ends the page both
carry that same `message`, bounded and word for word. Its whitespace is the one
thing not carried over: `_one_line` turns every run of whitespace or control
characters into a single space before `_truncate` bounds it, so the words are
the server's while the shape of the line is the provider's — one unsuccessful
attempt, one line, whatever the answer wrote into `message`.

Exception texts stay inside the hook, and `_record_exception` records only the
exception's type. The texts an answer produces — the 200 branch and the 4xx one —
are assembled from parsed fields, the code with its reading and the server's
`message`; a network failure renders whatever was in flight, and for it that is
the environment's proxy URL with its credentials. The one free-text field a parse failure fills,
`exception_message`, is worded from `_DECODER_MESSAGES` — an allowlist of the
standard decoder's own literals — plus a position; a message the decoder worded
any other way becomes `<other decoder message>`, since the pure-Python scanner
formats some of its messages around a character taken from the document.
`_summarize_error` and `_decoder_position` are structured, queryable fields;
what they provide is structure, not confidentiality — the body travels beside
them.

## Error policies
| Call-site | Policy |
|---|---|
| `AvitoCallsOperator.execute` | raises `ValueError` before any request for a `dag_id` of `.` or `..`, which would escape the per-DAG folder, or one containing a newline, which sanitizing would merge with another DAG's folder; `_build_path` raises the same, and also rejects a call date that is not `YYYY-MM-DD` before any file is written |
| `get_accounts` | catch-all → return `[]` (callers must tolerate empty list) |
| `_get_credentials` | raise `AirflowException` with a message containing `'client_id'` (missing creds) or the `account_id` value (not found / missing) |
| `parse_connection` | never raises; logs WARNINGs for skipped entries |
| `_request_calls_page` | raises `AirflowException` on a second consecutive refused authorization; other HTTP errors propagate from `_make_request`. A 429 and an error in an HTTP-200 body both wait out the declared rate-limit window, so exhausting the attempts sleeps through one window per retry — three of them — and the path through a token refresh doubles that, being two `_make_request` calls each with its own attempt budget: 372 s of sleep for one page at the limit. On top of it lie up to eight requests at `timeout=30`, the token request and the synchronous pushes to Loki, so the extreme case for a single page runs past ten minutes |
| `_fetch_token` | raises `AirflowException` naming the status alone, and the same for an answer carrying no `access_token`: the token endpoint answers a request the credentials made, and the task log carries parsed fields only |
| `_resolve_account_id` | a connection-read error propagates and aborts the export (never a silent `None`) |
| Reporting helpers in the `finally` guard | `_log_attempt` and `_emit_event` — `_attempt_reason`, `_event_level`, `_bounded_body` and the push itself — run inside one `try`, so a raise from any of them drops the line and the event with one DEBUG line naming the type — no WARNING, and the circuit breaker stays closed, unlike a push failure. The exception in flight is untouched |
| `LokiClient.push` | catch-all → one WARNING, then permanently disabled. A diagnostics failure never steers control flow: every exception leaving `_make_request` keeps its type, message and `__cause__`, and a push failure changes neither. What the classification helpers answer does decide whether the export goes on, but the decision is taken on the value a helper returned, never on the event. The one observable cost is wall-clock — the push is synchronous with a 2 s connect and 3 s read timeout, so an unresponsive Loki holds a single attempt for ~5 s before the circuit breaker fires; the read half bounds the quiet between bytes rather than the whole exchange, so a dribbling answer can hold it longer |
