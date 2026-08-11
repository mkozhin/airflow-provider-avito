# Domain & Architecture Context — airflow-provider-avito

## Domain concepts

| Term | Definition |
|---|---|
| **Call** (звонок) | A single CPA phone call record returned by the Avito `callsByTime` API. Canonical representation: 18-field dict produced by `AvitoHook._map_record`. First field is `account_id` — the cabinet's business id (the `account_id` selector in the multi-account form, or the connection's `login` in the single-account form), the provenance of the record. May be `None` in the single form when `login` is empty. |
| **Account / Cabinet** (кабинет) | An Avito advertiser account identified by a sanitised string id. Public identity only — no secrets. Represented by `Account(id)`. |
| **connection.extra** | JSON stored in the Airflow connection's *Extra* field. Two valid shapes: *single-form* (top-level `client_id` / `client_secret`) and *multi-form* (`accounts: [{id, client_id, client_secret}, ...]`). |
| **single-form** | `connection.extra` with top-level `client_id` / `client_secret` and no `accounts` key. Used when a single Avito account is sufficient. |
| **multi-form** | `connection.extra` with an `accounts` array. Each entry must have `id`; `client_id` / `client_secret` are required for actual API calls. |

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

### `AvitoHook._request_calls_page(offset, datetime_from) -> dict`
Private method that owns the full **auth-lifecycle** for one callsByTime page:
- Lazily caches `_credentials` — `_get_credentials` is called at most once per
  hook instance regardless of page count.
- Caches the OAuth token via `_get_token`.
- On HTTP 401 (`_AvitoAuthError`): resets `self._token`, fetches a fresh token,
  retries exactly once. Second 401 → `AirflowException`.

`get_calls` delegates all auth concerns here; its loop is pure pagination.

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
diagnostics are off and nothing is constructed or sent.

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

The event is an allowlist of scalar fields assembled in `_make_request`
(`hooks/avito.py`), bounded by `_truncate` / `_bounded_header` and classified by
`_summarize_calls` / `_summarize_error`. Raw response bodies, call records, the
API `error` object as a whole, and exception texts built from either of them
stay inside the hook — `_record_exception` deliberately records only the
exception's type. The one free-text field a parse failure fills,
`exception_message`, is worded from `_DECODER_MESSAGES` — an allowlist of the
standard decoder's own literals — plus a position; a message the decoder worded
any other way becomes `<other decoder message>`, since the pure-Python scanner
formats some of its messages around a character taken from the document.

## Error policies
| Call-site | Policy |
|---|---|
| `get_accounts` | catch-all → return `[]` (callers must tolerate empty list) |
| `_get_credentials` | raise `AirflowException` with a message containing `'client_id'` (missing creds) or the `account_id` value (not found / missing) |
| `parse_connection` | never raises; logs WARNINGs for skipped entries |
| `_request_calls_page` | raises `AirflowException` on second consecutive 401; other HTTP errors propagate from `_make_request` |
| `_resolve_account_id` | a connection-read error propagates and aborts the export (never a silent `None`) |
| `LokiClient.push` | catch-all → one WARNING, then permanently disabled. Diagnostics observe control flow, never steer it: every exception leaving `_make_request` keeps its type, message and `__cause__`, and a push failure changes neither. The one observable cost is wall-clock — the push is synchronous with a 2 s connect and 3 s read timeout, so an unresponsive Loki holds a single attempt for ~5 s before the circuit breaker fires; the read half bounds the quiet between bytes rather than the whole exchange, so a dribbling answer can hold it longer |
