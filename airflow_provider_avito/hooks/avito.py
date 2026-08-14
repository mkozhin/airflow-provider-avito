from __future__ import annotations

import json
import logging
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING

import requests
from airflow.exceptions import AirflowException
from airflow.hooks.base import BaseHook

if TYPE_CHECKING:
    from airflow_provider_avito.hooks.loki import LokiClient

log = logging.getLogger(__name__)

_RETRY_STATUSES = (429, 500, 502, 503, 504)
_BACKOFF_DELAYS = [1, 2, 4]

#: Seconds to wait out the endpoint's rate-limit window.  The API allows one
#: request a minute and names no moment at which the window resets, so a pause
#: shorter than the window repeats a request the limiter has just refused; the
#: two seconds of margin stand for what the answer leaves unsaid — where the
#: window's boundary falls and how long the request itself takes to reach it.
_RATE_LIMIT_DELAY = 62

#: Error codes for which a repeat brings back the same answer: the request
#: itself is what the server refuses.  Two sets of codes share the one ``code``
#: field — the business codes of ``CpaError`` (``swagger.json:315``) and the
#: HTTP-shaped ones of ``validatingError`` (``:948``) and ``notFoundError``
#: (``:879``) — and a malformed request is malformed in either spelling.
#: ``429`` and ``500`` stay out: those are the refusals the provider already
#: retries by HTTP status, and in a body they say the same thing.  Everything
#: named by neither this set nor :data:`_AUTH_ERROR_CODES` is retried.
_FATAL_ERROR_CODES = frozenset({1000, 1001, 1004, 400, 404})

#: Authorization codes in a body: the same meaning as HTTP 401, so they take
#: the same path — refresh the token and repeat once.  ``1002`` is
#: ``CpaError``'s spelling (``swagger.json:315``), ``401`` the HTTP-shaped one;
#: a refusal to authorize stays one whichever set spells it.
_AUTH_ERROR_CODES = frozenset({1002, 401})

#: Reading for a code, for the task log.  Covers every code the specification
#: names: the business codes of ``CpaError`` (``swagger.json:315``) and the
#: HTTP-shaped ones of ``validatingError`` (``:948``), ``notFoundError``
#: (``:879``), ``tooManyRequestsError`` (``:929``) and ``serviceError``
#: (``:904``).  A code from outside the specification is printed bare.
_ERROR_CODE_MEANINGS: dict[int, str] = {
    1000: "пустой запрос",
    1001: "ошибка валидации",
    1002: "ошибка авторизации",
    1003: "внутренняя ошибка Avito",
    1004: "не найдено",
    400: "ошибка валидации",
    401: "ошибка авторизации",
    404: "не найдено",
    429: "превышен лимит запросов",
    500: "внутренняя ошибка сервера",
}

_PAGE_LIMIT = 1000

#: The one endpoint this provider instruments: every diagnostic event describes
#: a request to it, which is why both the request and the event name it here.
_CALLS_URL = "https://api.avito.ru/cpa/v2/callsByTime"

#: Character budget for a free-text diagnostic string (error messages).
_TEXT_LIMIT = 300

#: A run of whitespace or control characters in text the server wrote, replaced
#: by a single space before that text travels.  The task log gives one
#: unsuccessful attempt exactly one line, and a ``message`` holding a line break
#: would write several — a reader, or an alert counting lines, would see
#: attempts that never happened.
_WHITESPACE_RUN_RE = re.compile(r"[\s\x00-\x1f\x7f-\x9f]+")

#: Character budget for a response header value copied into an event.
_HEADER_LIMIT = 32

#: Character budget for a raw response body copied into an event.  Counted in
#: characters while Loki's line limit counts bytes: a body of control
#: characters, the widest they get after JSON escaping, makes a line of about
#: 200 KB against Loki's 256 KB default (``limits_config.max_line_size``).
_BODY_LIMIT = 32768

#: Encoding a response body is decoded with unless the server named one itself.
_ASSUMED_ENCODING = "utf-8"

#: Reads the ``charset`` parameter out of a ``Content-Type`` header, which is
#: the only place the server states an encoding of its own.
_CHARSET_RE = re.compile(r'charset\s*=\s*"?([\w.:+-]+)"?', re.IGNORECASE)

#: Marks a body cut to :data:`_BODY_LIMIT`; counted against the same budget.
#: Spelled out rather than the bare ellipsis :func:`_truncate` uses: on a 32 KB
#: body a single character would not read as a deliberate cut.
_TRUNCATED_SUFFIX = "…[truncated]"

#: Stands in for the live token where a response echoes it back.  The event
#: treats the token in two ways, one per channel: the answer redacts it —
#: :func:`_bounded_body` puts this marker where the value stood — while the
#: request masks it, :func:`_mask_token` keeping its ends so two tokens read
#: apart.
_TOKEN_REDACTED = "<token>"

#: Characters of a bearer token kept at each end of its masked form.
_TOKEN_HEAD = 6
_TOKEN_TAIL = 4

#: Shortest token described by its ends rather than replaced whole: twice what
#: the mask shows, so at least half of any masked value stays hidden.
_TOKEN_MIN_LENGTH = 2 * (_TOKEN_HEAD + _TOKEN_TAIL)

#: Outcome a diagnostic event carries until the attempt determines its own.
#: It never reaches Loki: the safety net in ``_make_request`` replaces it.
_OUTCOME_UNKNOWN = "unknown"

#: JSON decoder messages copied into a diagnostic event verbatim.  Each is a
#: fixed literal of the standard decoder — the C scanner and the pure-Python
#: one together — naming the parse failure without quoting the document.  The
#: pure-Python scanner also formats two of its messages around a character
#: taken from the document (``Invalid \escape: 'q'``, ``Invalid control
#: character '\t' at``); those fall outside this set and are reported as
#: :data:`_DECODER_MESSAGE_OTHER`.
_DECODER_MESSAGES = frozenset(
    {
        "Expecting value",
        "Expecting ',' delimiter",
        "Expecting ':' delimiter",
        "Expecting property name enclosed in double quotes",
        "Extra data",
        "Unterminated string starting at",
        "Invalid control character at",
        "Invalid \\escape",
        "Invalid \\uXXXX escape",
    }
)

#: Stands in for a decoder message outside :data:`_DECODER_MESSAGES`.
_DECODER_MESSAGE_OTHER = "<other decoder message>"

#: Canonical ordered tuple of call record field names.
#: This is the single source of truth for field names and their order.
#: ``AvitoHook._map_record`` returns a dict whose keys follow this order;
#: ``AvitoCallsOperator._CSV_FIELDS`` is derived from this tuple so that
#: CSV column order matches exactly.
#: ``account_id`` is first: it is the cabinet's business identifier — the
#: ``account_id`` selector in the multi-account form, or ``login`` in the
#: single form (``None`` when no ``login`` is set). It is *not* the OAuth2
#: ``client_id``.
CALL_FIELDS: tuple[str, ...] = (
    "account_id",
    "id",
    "buyer_phone",
    "seller_phone",
    "virtual_phone",
    "create_time",
    "start_time",
    "date",
    "duration",
    "waiting_duration",
    "price",
    "price_rub",
    "status_id",
    "status",
    "item_id",
    "group_title",
    "is_arbitrage_available",
    "record_url",
)

_SANITIZE_RE = re.compile(r"[^\w-]")


class _AvitoAuthError(Exception):
    """Raised by _make_request on a refused authorization, so the caller can refresh and retry.

    Two answers raise it: HTTP 401, and a code from :data:`_AUTH_ERROR_CODES`
    inside the body of an HTTP-200 answer.
    """


@dataclass
class Account:
    """Public identity of an Avito account (cabinet). No secrets.

    The `id` is sanitized on creation: any character outside ``[\\w-]`` is
    replaced with ``_``.
    """

    id: str

    def __post_init__(self) -> None:
        self.id = _SANITIZE_RE.sub("_", self.id)


@dataclass
class AccountCredentials:
    """Internal credential holder for an Avito account. Contains secrets.

    ``id`` is sanitized on creation (same rule as :class:`Account`).
    ``id=None`` is used exclusively for the top-level single-form entry.
    """

    id: str | None
    client_id: str | None
    client_secret: str | None

    def __post_init__(self) -> None:
        if self.id is not None:
            self.id = _SANITIZE_RE.sub("_", self.id)


@dataclass
class AvitoConnectionConfig:
    """Parsed representation of an Avito connection's ``extra`` field.

    ``accounts`` — list of multi-form entries (from the ``accounts`` array).
    ``single``   — top-level ``client_id``/``client_secret`` (single-account
                   form); ``None`` when neither key is present.
    """

    accounts: list[AccountCredentials]
    single: AccountCredentials | None


def _redact(entry: object) -> object:
    """Return *entry* with credential fields masked for safe log output.

    If *entry* is a dict, ``client_id`` and ``client_secret`` values are
    replaced with ``'***'``.  All other types are returned unchanged.
    """
    if not isinstance(entry, dict):
        return entry
    return {k: ("***" if k in ("client_id", "client_secret") else v) for k, v in entry.items()}


def _mask_token(token: object) -> str:
    """Return a bearer token reduced to its ends, enough to tell tokens apart.

    Only a value of exactly ``str`` is described at all: a subclass owns the
    length and slicing used below, and anything else would have to be rendered
    through code of its own.  A token shorter than :data:`_TOKEN_MIN_LENGTH` is
    replaced whole, so what the mask shows is never most of the value.  Runs
    while a diagnostic event is assembled, so it never raises.
    """
    if type(token) is not str or len(token) < _TOKEN_MIN_LENGTH:
        return "***"
    return f"{token[:_TOKEN_HEAD]}…{token[-_TOKEN_TAIL:]}"


def _truncate(value: str, limit: int = _TEXT_LIMIT, *, suffix: str = "…") -> str:
    """Bound a free-text diagnostic string to at most *limit* characters.

    The *suffix* marking the cut counts toward the limit, so the result never
    exceeds it; a limit too small to hold both a character of the value and the
    suffix yields as much of the suffix as fits.
    """
    if limit <= 0:
        return ""
    if len(value) <= limit:
        return value
    if limit <= len(suffix):
        return suffix[:limit]
    return value[: limit - len(suffix)] + suffix


def _one_line(value: str) -> str:
    """Flatten text the server wrote onto a single line of single spaces.

    Every run of whitespace or control characters becomes one space and the ends
    are trimmed, so the result holds no line break, no carriage return and no
    escape sequence a terminal would act on.  Text that says nothing else comes
    back empty, and the caller reads that as no text at all.

    Applied before the budget in :func:`_truncate`, so what the limit counts is
    the flattened form.
    """
    return _WHITESPACE_RUN_RE.sub(" ", value).strip()


def _is_falsy_calls(calls: object) -> bool:
    """Whether a ``calls`` value that is not a list is an empty one.

    Separates a present-but-empty ``calls`` from a value that is neither a list
    nor empty, so the label says which of the two the body carried.  A value
    whose own ``__bool__`` raises is the loud half and is reported as such.
    Never raises.
    """
    try:
        return not calls
    except Exception:
        return False


def _unwrap_payload(data: dict) -> object:
    """Return the object a page's fields sit in: ``data["result"]``, or *data* itself.

    The endpoint answers both the documented ``{"calls": [...]}`` shape and the
    ``{"result": {"calls": [...]}}`` shape, and where the page sits is one fact
    kept in one place: :func:`_summarize_calls` reads a body's shape through
    this step and ``get_calls`` takes the page out through it.

    Reads *data* the way any body of unknown provenance is read — a ``dict.get``
    of a subclass runs code of its own — so a caller wanting the answer never to
    raise runs it inside its own guard.
    """
    return data.get("result", data)


def _summarize_calls(data: object) -> tuple[int | None, bool, str]:
    """Return (calls_count, shape_ok, payload_kind) for a raw body.

    The body is unwrapped by :func:`_unwrap_payload`, the same step ``get_calls``
    takes to reach the page.

    Never raises, and the guarantee is whole rather than a property of the
    values a real body holds: the answer decides whether the export goes on, and
    a body of unknown provenance answers ``dict.get``, the ``in`` test and the
    truthiness of a value with code of its own.  A body that refuses to be read
    that way is one nobody can read a page out of — ``"non_dict"``.

    ``shape_ok=True`` names the one body an export may go on reading: ``calls``
    is a list and every element of it is a dict.  Anything else — an unwrapped
    payload that isn't a dict, an absent or non-list ``calls``, a list holding
    a non-dict — answers ``False``, and :meth:`AvitoHook._make_request` ends the
    attempt on that answer.  ``calls_count`` is None whenever there is no list
    to count.

    ``payload_kind`` is a bounded label naming the level at which the body
    stopped matching, and the refusal is worded from it: it picks the outcome
    the event carries and :func:`_describe_unreadable_body` quotes it into both
    the exception that ends the attempt and the line the attempt logs.

    * ``"dict"`` — the body unwraps to a dict holding ``calls``, whether that
      value is the list it promises or an empty one of another type.
    * ``"calls_absent"`` — the unwrapped payload has no ``calls`` key at all.
    * ``"calls_non_list"`` — ``calls`` holds a non-empty value that is not a
      list.
    * ``"result_non_dict"`` — ``result`` holds something other than a dict.
    * ``"non_dict"`` — the body itself isn't a dict.

    A well-formed page, including the empty one that means "no calls in this
    period", is ``"dict"`` with ``shape_ok=True``; it is the only combination
    that leaves the task green.
    """
    try:
        if not isinstance(data, dict):
            return None, False, "non_dict"
        payload = _unwrap_payload(data)
        if not isinstance(payload, dict):
            return None, False, "result_non_dict"
        if "calls" not in payload:
            return None, False, "calls_absent"
        calls = payload.get("calls")
        if not isinstance(calls, list):
            return None, False, "dict" if _is_falsy_calls(calls) else "calls_non_list"
        return len(calls), all(isinstance(c, dict) for c in calls), "dict"
    except Exception:
        return None, False, "non_dict"


def _summarize_error(error: object) -> tuple[int | None, str | None]:
    """Allowlist extractor for the ``error`` field: only ``code``/``message``, truncated.

    Values of an unexpected type are described by their type rather than
    serialized, at both levels — a non-dict ``error`` and a non-str ``message``
    — so the pair stays a short, queryable summary of the failure whatever the
    server put in ``error``, and a dashboard can group by it.  A message is copied
    only at exactly ``str``: a subclass could redefine the length and slicing
    :func:`_truncate` relies on.  Defensive against odd values: must not itself
    raise and mask the real ``AirflowException``.

    The message is flattened onto one line by :func:`_one_line` before it is
    bounded.  The same pair words the line an unsuccessful attempt logs, and the
    task log gives that attempt exactly one line; the server writes the message,
    so the line break that would split it into several is not the server's to
    place.  A message that flattens to nothing is reported as no message.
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
    message = _one_line(message)
    return code, _truncate(message) if message else None


def _find_error(data: object) -> object | None:
    """Return the ``error`` object a raw body carries, or ``None``.

    Avito writes a refusal into three shapes, and this is the whole list — not
    every shape the specification describes:

    * ``{"result": {"error": {…}}}`` — ``InternalError``/``OpenApiError``.
      Checked first, because this is the shape the endpoint sends in practice.
    * ``{"error": {…}}`` — ``CpaError``, the shape ``swagger.json`` documents
      for ``callsByTime``.
    * ``{"result": {"code": …, "message": …}}`` — ``OpenApiErrorOld``.  Both
      keys are required, ``code`` has to say something and ``calls`` must be
      absent, so that ``{"result": {}}`` stays a body without ``calls`` rather
      than an error without a code.  No response of this shape has arrived from
      this endpoint yet; it is here because the specification describes it.

    Only the ``result`` key is unwrapped for the third shape: ``code`` and
    ``message`` at the top level belong to no described shape.

    Every shape is taken on truthiness rather than on ``isinstance(dict)``: a
    non-dict ``error`` is still an error, which :func:`_summarize_error`
    describes by its type, and a ``code`` of ``0`` names no refusal anyone can
    act on.

    Never raises.  The body normally comes from ``resp.json()`` and holds
    standard types, but the same path runs against a substituted response, so
    ``dict.get`` of a subclass, the ``in`` test and the truthiness of a value
    can each run code of their own.  All three live inside one ``try``, and a
    body that refuses to be read carries no error anyone can name — that is
    ``None``, not an exception.
    """
    try:
        if not isinstance(data, dict):
            return None
        result = data.get("result")
        if isinstance(result, dict):
            error = result.get("error")
            if error:
                return error
        error = data.get("error")
        if error:
            return error
        if isinstance(result, dict) and "calls" not in result:
            if result.get("code") and "message" in result:
                return result
        return None
    except Exception:
        return None


def _describe_error_code(code: int) -> str:
    """Spell a code out for the task log: ``"1003 (внутренняя ошибка Avito)"``.

    A code the specification does not name is printed bare — ``"1099"`` — since
    inventing a reading for it would say more than is known.  The argument is a
    code and only a code: :func:`_summarize_error` hands over ``int | None``,
    and the caller assembles the line without this part when there is no code.
    """
    meaning = _ERROR_CODE_MEANINGS.get(code)
    return f"{code} ({meaning})" if meaning else str(code)


def _describe_error(code: int | None, message: str | None) -> str:
    """Read a refusal out of its two parsed parts, for a human.

    The composition is the same wherever the refusal is told — the line an
    attempt logs and the text of the exception that ends the page: the code with
    its reading first, the server's own message after it.  Either part may be
    missing, and the phrase then holds what there is.  ``message`` arrives
    already bounded by :func:`_summarize_error`.
    """
    head = f"code {_describe_error_code(code)}" if code is not None else None
    if head is not None and message:
        return f"{head}: {message}"
    return head or message or "no code and no message"


def _stamp_response_error(event: dict, resp: object) -> None:
    """Copy the refusal a non-200 answer carries onto *event*.

    The body goes through the same :func:`_find_error` and :func:`_summarize_error`
    as an HTTP-200 one, so the exception, the line the attempt logs and the
    event's ``error_code``/``error_message`` tell one failure in one set of
    terms: a dashboard grouping by ``error_code`` sees the refusals that came
    with a status as well as the ones that came inside a 200.  An answer that
    names no error this way — HTML from a proxy, an empty answer, a ``json()``
    that raises — leaves the pair as it found it and is described by its status
    alone.

    Parsing the whole document is what ``resp.json()`` costs, and it is the same
    cost the HTTP-200 branch pays: what :func:`_bounded_body` bounds is the copy
    the event carries away, not the parse every branch needs.

    Never raises.  It runs with the branch's own exception about to be built, so
    a body that refuses to be read must leave both the type of that exception
    and the reason for it exactly as they are.
    """
    try:
        error = _find_error(resp.json())
        if error is not None:
            event["error_code"], event["error_message"] = _summarize_error(error)
    except Exception:
        pass


def _describe_unreadable_body(event: dict) -> str:
    """Say what a body held instead of a page, in the terms the event describes it in.

    ``payload_kind`` names the level at which the body stopped matching, and
    ``calls_count`` separates the two defects that share the ``"dict"`` label: a
    ``calls`` that is present but empty of another type counts nothing, while a
    list holding non-dict elements counts them.  The exception that ends the
    attempt and the line it logs are built from this one phrase, so a reader
    comparing the two never has to reconcile them.

    Reads the event's own keys, so it runs on an event this module assembled;
    both the raising path and the reporting guard call it, and neither has room
    for a failure of its own.
    """
    detail = f"payload_kind={event['payload_kind']}"
    if event["calls_count"] is not None:
        detail = f"{detail}, calls_count={event['calls_count']}"
    return f"no readable calls ({detail})"


def _attempt_reason(event: dict) -> str:
    """Read a finished attempt as the phrase naming why it failed.

    Assembled from parsed fields only — the HTTP status, the error code with its
    reading, the server's message, the label naming what the body held instead
    of a page, the position a JSON document broke at, the type of a network
    failure.  The raw answer belongs to the other channel: it travels in the
    event's ``response_body``, bounded and with the token cut out, and never
    reaches the task log (see CONTEXT.md).

    An error found in an HTTP-200 body is named even when it carries neither a
    code nor a message, since a bare ``HTTP 200`` would otherwise read as an
    attempt that went well.

    Reads the event's own keys, so it runs on an event this module assembled.
    """
    status = event["http_status"]
    parts = [f"HTTP {status}" if status is not None else "no response"]
    outcome = event["outcome"]
    code, message = event["error_code"], event["error_message"]
    if code is not None or message:
        parts.append(_describe_error(code, message))
    elif outcome in ("api_error", "auth_error") and status == 200:
        # A 200 reaches these outcomes only through an error found in its body,
        # so an error that named neither part of itself is the whole reason the
        # attempt ended — and the line would otherwise carry a status that says
        # the request went well.
        parts.append(f"error with {_describe_error(code, message)}")
    if outcome in ("empty_shape", "unexpected_error") and event["payload_kind"] is not None:
        parts.append(_describe_unreadable_body(event))
    elif outcome == "invalid_json":
        position = event["exception_message"]
        parts.append(f"invalid JSON ({position})" if position else "invalid JSON")
    elif outcome in ("network_error", "unexpected_error") and event["exception_type"] is not None:
        parts.append(event["exception_type"])
    return ", ".join(parts)


def _log_attempt(event: dict, retry_delay: float | None) -> None:
    """Write the one task-log line an unsuccessful attempt leaves behind.

    Every outcome but ``success`` gets a line, the last attempt of a page
    included: the attempt after which the task fails is the one whose reason is
    wanted most, and a chronicle that stopped one line short of it would answer
    the question "what was tried, and why did it end" everywhere except there.
    The final line differs by what it lacks — ``Retrying in N s`` appears only
    where a pause really follows, so a reader and a test tell the two apart by
    the same word.

    The frame is English, like the rest of the module's lines; the reading of a
    code is Russian, like the values of ``_STATUS_MAP``.
    """
    line = (
        f"Avito callsByTime offset={event['offset']}: "
        f"attempt {event['attempt']}/{event['max_attempts']} failed — "
        f"{_attempt_reason(event)}"
    )
    if retry_delay is not None:
        line = f"{line}. Retrying in {retry_delay} s"
    log.warning("%s", line)


def _bounded_header(value: object) -> str | None:
    """Bound a response header value to a short, diagnostics-sized string.

    Only a value of exactly type ``str`` is copied.  Anything else the response
    object hands over is described by its type, the same policy
    :func:`_summarize_error` applies to a non-str ``message``: converting an
    unknown object would run its own ``__str__`` and put whatever that returns
    into the event, and a ``str`` subclass could redefine truthiness, length and
    slicing — the operations used below.  Runs inside the instrumented request,
    on the path that decides whether a 429 is retried, so it never raises and
    never turns a retryable status into a hard failure.
    """
    if value is None:
        return None
    if type(value) is not str:
        return f"<non-str header: {type(value).__name__}>"
    if not value:
        return None
    return _truncate(value, limit=_HEADER_LIMIT)


def _drop_cut_token(text: str, token: str) -> str:
    """Replace a trailing beginning of *token* in *text* with :data:`_TOKEN_REDACTED`.

    A slice taken at a fixed size can land inside an echoed token, and the piece
    left behind is no longer the exact value that the search for whole
    occurrences cuts out.  The guarantee is about the value, so the longest
    ending of *text* that starts *token* goes as well.  What that costs is a few
    characters of a body already cut short, and they leave the same marker
    behind as the occurrences before them.
    """
    for size in range(min(len(token) - 1, len(text)), 0, -1):
        if text.endswith(token[:size]):
            return text[: len(text) - size] + _TOKEN_REDACTED
    return text


def _declared_charset(resp: object) -> str | None:
    """Return the charset the server named in ``Content-Type``, or ``None``.

    ``Response.encoding`` cannot answer this question: ``requests`` fills
    ``ISO-8859-1`` in for any ``text/*`` answer that names no charset, so that
    value stands both for a guess of its own and for a statement by the server,
    and a Russian-language error page from a proxy would arrive as mojibake if
    the guess were believed.  The header carries only what the server wrote.

    Only a header of exactly type ``str`` is read; a response object of unknown
    provenance is treated as one that named nothing.
    """
    headers = getattr(resp, "headers", None)
    value = headers.get("Content-Type") if hasattr(headers, "get") else None
    if type(value) is not str:
        return None
    match = _CHARSET_RE.search(value)
    return match.group(1) if match else None


def _strip_token(text: str, token: object, *, cut: bool) -> str | None:
    """Return *text* with every trace of the live token replaced, or ``None``.

    Whole occurrences go first; *cut* says the text came from a slice taken at
    the byte budget, where the last occurrence can be a beginning of the token
    rather than all of it.  ``None`` means the text must not travel at all: an
    answer that spells the token out in an encoding it never named — UTF-16 read
    as UTF-8 leaves every character of it standing between NULs — puts the value
    out of reach of both searches, and the value outranks the diagnostic.

    A token that is not a non-empty ``str`` names no value to look for, so the
    text passes through untouched.
    """
    if not isinstance(token, str) or not token:
        return text
    text = text.replace(token, _TOKEN_REDACTED)
    if cut:
        text = _drop_cut_token(text, token)
    if token in text.replace("\x00", ""):
        return None
    return text


def _bounded_body(resp: object, token: object) -> str | None:
    """Return the response text bounded to :data:`_BODY_LIMIT`, or ``None``.

    Decodes a bounded slice of the raw bytes rather than reading
    ``Response.text``.  The answer is whole in memory by the time the request
    returns, so what the slice bounds is the work spent on it — the decode and
    the copy the event carries away — and a proxy that answered with megabytes
    costs the same here as one that answered with kilobytes.  That matters
    because this runs inside ``finally``, with an exception in flight.

    A body that goes on past that slice ends with :data:`_TRUNCATED_SUFFIX`, and
    the bytes left behind are what puts it there: an answer cut short says so
    whatever its encoding decoded to and however much of it redaction removed.

    The charset the server named in ``Content-Type`` decides how the bytes are
    read, and :data:`_ASSUMED_ENCODING` stands in when it named none or named a
    codec Python does not know — a body no one can read is worth less here than
    one read on a good assumption.

    Runs inside the instrumented request, so it never raises on the failures it
    exists for: a missing response, bytes that cannot be read or decoded, and a
    token that answers with code of its own are reported as the absence of a
    value, never as an exception that would change what the caller sees.

    The live token is cut out of the text by :func:`_strip_token`: a server or a
    proxy can echo the ``Authorization`` header back in an error body, and the
    token is the one secret this event never carries.  An answer that keeps the
    token out of that helper's reach is dropped whole.
    """
    if resp is None:
        return None
    budget = _BODY_LIMIT * 4
    try:
        # Four bytes is the widest a UTF-8 character gets, so the slice always
        # holds at least `_BODY_LIMIT` characters; the truncation below trims
        # the rest.
        raw = resp.content[:budget]
        charset = _declared_charset(resp) or _ASSUMED_ENCODING
        try:
            text = raw.decode(charset, errors="replace")
        except LookupError:
            text = raw.decode(_ASSUMED_ENCODING, errors="replace")
        if type(text) is not str:
            # A response object of unknown provenance: whatever its bytes
            # decoded to would answer the search for the token with code of its
            # own.
            return None
        # One byte past the budget is what tells an answer that ends there from
        # one that goes on.  Four bytes per character — UTF-32, or UTF-8 spent
        # entirely on emoji — decode the slice to exactly `_BODY_LIMIT`
        # characters, and the length of the text alone would call such a body
        # whole.
        dropped = bool(resp.content[budget : budget + 1])
        text = _strip_token(text, token, cut=dropped)
    except Exception:
        return None
    if text is None:
        return None
    if dropped:
        # The bytes left behind are what the mark reports, so it stays even
        # where redaction shrank the text back under the budget.
        text += _TRUNCATED_SUFFIX
    return _truncate(text, _BODY_LIMIT, suffix=_TRUNCATED_SUFFIX)


def _decoder_position(exc: BaseException) -> str | None:
    """Describe where JSON decoding gave up, or return ``None`` when unknowable.

    Only :class:`json.JSONDecodeError` is described, and only through wording
    this module chose in advance: the message is copied when it is one of the
    literals in :data:`_DECODER_MESSAGES` and replaced by
    :data:`_DECODER_MESSAGE_OTHER` otherwise, so ``exception_message`` stays a
    description of the failure rather than a quote from the document.  The
    document itself reaches the event through ``response_body``, where it is
    bounded and has the token cut out.  The coordinates are counted in the
    document and carry nothing from it.  Any other ``ValueError`` — a
    third-party decoder, a response object of unknown provenance — may quote
    what it was parsing and is left to ``exception_type`` alone.

    The value is rebuilt from the exception's own attributes rather than taken
    from its ``__str__``, and every attribute is used only at the exact type it
    is expected in.  Runs with a real exception in flight, so it never raises.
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


def _event_level(event: dict) -> str:
    """Return the severity of a finished attempt: ``info``, ``warn`` or ``error``.

    Answers "is the answer intelligible, and is there still hope", not "did the
    task fail": an answer nobody can read a page out of is an error at once,
    while an answer the next attempt may still fix is a warning.

    An empty page past the first one is how pagination ends, so it is routine;
    an empty first page means the period holds no calls at all.  A 401 before the
    token refresh is the token expiring, which fixes itself; a 401 after it means
    access did not come back.  A retryable status still has an attempt left is a
    warning; the last one is a failure.  An error in the body of an HTTP-200 is
    read the same way, with the code as the second question: an attempt left and
    a code outside :data:`_FATAL_ERROR_CODES` still has a repeat ahead of it and
    is a warning, while a fatal code has nothing ahead of it at any attempt.

    The level stays a policy about what is worth acting on rather than a copy of
    the outcome, which is why one outcome can carry two levels.

    Reads the event's own keys, so it runs on an event this module assembled.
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
    if outcome == "api_error" and event["attempt"] < event["max_attempts"]:
        return "error" if event["error_code"] in _FATAL_ERROR_CODES else "warn"
    return "error"


def _new_event(
    *,
    offset: int,
    datetime_from: str,
    attempt: int,
    max_attempts: int,
    after_refresh: bool,
    account_id: str | None,
) -> dict:
    """Return a diagnostic event with every field of the schema present.

    The full field list of schema version 2 lives here: fields the attempt has
    yet to determine start as ``None``, so the key set of a pushed event is the
    same whatever happens to the request.
    """
    return {
        "schema_version": 2,
        "outcome": _OUTCOME_UNKNOWN,
        "level": None,
        "offset": offset,
        "date_time_from": datetime_from,
        "attempt": attempt,
        "max_attempts": max_attempts,
        "after_token_refresh": after_refresh,
        "account_id": account_id,
        "sent_at": datetime.now(timezone.utc).isoformat(),
        # The verb is spelled out here because the request goes out through
        # `requests.post`, which names it in the call itself; the URL is the one
        # part of the line the event and the request read from the same place.
        "request_method": "POST",
        "request_url": _CALLS_URL,
        "request_headers": None,
        "request_body": None,
        "http_status": None,
        "duration_ms": None,
        "calls_count": None,
        "calls_shape_ok": None,
        "payload_kind": None,
        "error_code": None,
        "error_message": None,
        "exception_type": None,
        "exception_message": None,
        "rate_limit_limit": None,
        "rate_limit_remaining": None,
        "response_body": None,
    }


def _classify_ok_body(event: dict, data: object) -> bool:
    """Describe an HTTP-200 body on *event* and answer whether it may be read.

    Fills in counts, shape and the outcome so far, and returns the same
    ``calls_shape_ok`` the event receives.  The caller decides on the returned
    value rather than on ``event["calls_shape_ok"]``: reading the event back
    would make the diagnostics schema part of the export's behaviour, so that
    editing the set of fields would edit what the provider does.  Never raises.
    """
    count, shape_ok, kind = _summarize_calls(data)
    event["calls_count"], event["calls_shape_ok"], event["payload_kind"] = count, shape_ok, kind
    if kind == "non_dict":
        event["outcome"] = "unexpected_error"
    else:
        # `success` covers a well-formed page (including an empty one, meaning
        # "no calls in this period"); `empty_shape` flags a body in which no
        # `calls` list of dicts was recognised, and `payload_kind` names the
        # level at which it stopped matching.
        event["outcome"] = "success" if shape_ok else "empty_shape"
    return shape_ok


def _stamp_duration(event: dict, started: float) -> None:
    """Record how long the request took, in milliseconds since *started*."""
    event["duration_ms"] = round((time.monotonic() - started) * 1000)


def _record_rate_limit(event: dict, resp: requests.Response) -> None:
    """Copy the two rate-limit headers Avito documents for 429 onto *event*, bounded."""
    event["rate_limit_limit"] = _bounded_header(resp.headers.get("X-RateLimit-Limit"))
    event["rate_limit_remaining"] = _bounded_header(resp.headers.get("X-RateLimit-Remaining"))


def _record_exception(event: dict, exc: BaseException) -> None:
    """Stamp the exception's type onto *event*, keeping the first one recorded.

    Only the type: an exception text reaching this point is assembled for a
    human reading the task log, and it carries the server's own ``message``,
    which the server is free to quote a token back into, or — for a network
    failure — the environment's proxy URL, credentials included.  The event
    describes the same failure through
    fields it builds itself: ``error_code`` and ``error_message`` from the API's
    ``error`` object, ``response_body`` from a bounded slice of the answer with
    the token cut out, and the type alone for a network failure, where there is
    no response at all.  The one outcome whose text is safe by construction
    (``invalid_json``) fills ``exception_message`` itself.
    """
    if event["exception_type"] is None:
        event["exception_type"] = type(exc).__name__


def _emit_event(loki: LokiClient, event: dict, resp: object, token: str) -> None:
    """Finish *event* with the two fields the push needs and hand it to *loki*.

    The level table is the content policy as well as the severity: an
    intelligible answer stays in the process, everything else travels with its
    body.  Moving a row between levels changes what leaves the process.

    A sink whose circuit breaker has tripped drops the event on arrival, so
    nothing is spent filling one nobody will read; a sink that offers ``push``
    alone counts as ready.  That question is asked here rather than at the call
    site: a sink answers it in code of its own, and this runs with an exception
    in flight that no answer of its may replace.
    """
    if not getattr(loki, "enabled", True):
        return
    event["level"] = _event_level(event)
    if event["level"] != "info":
        event["response_body"] = _bounded_body(resp, token)
    loki.push(event)


def parse_connection(extra: dict) -> AvitoConnectionConfig:
    """Parse ``connection.extra`` into :class:`AvitoConnectionConfig`.

    Best-effort: never raises.  Skips non-dict entries and entries missing
    ``id`` (emits WARNING).  Deduplicates by sanitized id, keeping the first
    occurrence (WARNING).  Top-level ``client_id``/``client_secret`` become
    ``single``.
    """
    raw_accounts = extra.get("accounts")
    if not isinstance(raw_accounts, list):
        if raw_accounts is not None:
            log.warning(
                "'accounts' field is not a list (got %s). Ignoring.",
                type(raw_accounts).__name__,
            )
        raw_accounts = []
    accounts: list[AccountCredentials] = []
    seen: set[str] = set()

    for entry in raw_accounts:
        if not isinstance(entry, dict):
            log.warning("Skipping non-dict account entry (got %s)", type(entry).__name__)
            continue
        if "id" not in entry or entry["id"] is None:
            log.warning("Skipping account entry: 'id' is missing or None: %r", _redact(entry))
            continue
        if not isinstance(entry["id"], str):
            log.warning(
                "Skipping account entry: 'id' must be a string, got %r: %r",
                type(entry["id"]).__name__,
                _redact(entry),
            )
            continue
        original_id = entry["id"]
        ac = AccountCredentials(
            id=original_id,
            client_id=entry.get("client_id"),
            client_secret=entry.get("client_secret"),
        )
        if ac.id in seen:
            log.warning(
                "Duplicate account id after sanitization: %r becomes %r. "
                "Keeping the first, skipping the second.",
                original_id,
                ac.id,
            )
        else:
            seen.add(ac.id)
            accounts.append(ac)

    client_id = extra.get("client_id")
    client_secret = extra.get("client_secret")
    single: AccountCredentials | None = (
        AccountCredentials(id=None, client_id=client_id, client_secret=client_secret)
        if client_id is not None or client_secret is not None
        else None
    )

    return AvitoConnectionConfig(accounts=accounts, single=single)


def get_accounts(conn_id: str) -> list[Account]:
    """Read accounts from the Airflow connection extra field.

    Returns a list of :class:`Account` objects (sanitized ids). Returns ``[]``
    on any error (missing connection, missing key, etc.) — callers must not
    raise.

    Duplicate sanitized ids are deduplicated: only the first account is kept
    and a WARNING is logged.  The top-level single-form entry (``client_id`` /
    ``client_secret`` without an ``accounts`` array) is **not** included.
    """
    try:
        conn = BaseHook.get_connection(conn_id)
        config = parse_connection(conn.extra_dejson)
        return [Account(id=ac.id) for ac in config.accounts if ac.id is not None]
    except Exception:
        log.warning(
            "Could not load accounts from connection %r. Returning empty list.",
            conn_id,
            exc_info=True,
        )
        return []


class AvitoHook(BaseHook):
    conn_name_attr = "avito_conn_id"
    default_conn_name = "avito_default"
    conn_type = "http"
    hook_name = "Avito CPA API"

    def __init__(
        self,
        avito_conn_id: str = default_conn_name,
        account_id: str | None = None,
        loki: LokiClient | None = None,
    ) -> None:
        super().__init__()
        self.avito_conn_id = avito_conn_id
        self.account_id = account_id
        self._token: str | None = None
        self._credentials: tuple[str, str] | None = None
        #: Optional diagnostics sink; ``None`` disables event emission entirely.
        self._loki = loki
        #: The account id diagnostic events report, refreshed by every ``get_calls``.
        self._resolved_account_id: str | None = None

    def _get_credentials(self) -> tuple[str, str]:
        """Return (client_id, client_secret) for the configured account."""
        conn = self.get_connection(self.avito_conn_id)
        config = parse_connection(conn.extra_dejson)

        if self.account_id is not None:
            for ac in config.accounts:
                if ac.id == self.account_id:
                    if not ac.client_id or not ac.client_secret:
                        raise AirflowException(
                            f"Account id={self.account_id!r} found in connection "
                            f"{self.avito_conn_id!r} but is missing required "
                            f"'client_id' or 'client_secret' fields"
                        )
                    return ac.client_id, ac.client_secret
            raise AirflowException(
                f"Account id={self.account_id!r} not found in connection "
                f"{self.avito_conn_id!r} extra.accounts"
            )

        if config.single is None or not config.single.client_id or not config.single.client_secret:
            raise AirflowException(
                f"Connection {self.avito_conn_id!r} extra is missing "
                f"'client_id' or 'client_secret' and no account_id was provided."
            )
        return config.single.client_id, config.single.client_secret

    def _fetch_token(self, client_id: str, client_secret: str) -> str:
        """Fetch a new OAuth2 access token using client_credentials grant.

        A refusal is told by its status alone.  The token endpoint answers a
        request the credentials made, and its body is as free to quote them back
        as any other answer is; the task log is the channel that carries parsed
        fields only, and this request writes into the same one.
        """
        url = "https://api.avito.ru/token/"
        try:
            resp = requests.post(
                url,
                data={
                    "grant_type": "client_credentials",
                    "client_id": client_id,
                    "client_secret": client_secret,
                },
                timeout=30,
            )
        except requests.RequestException as e:
            raise AirflowException(f"Token request to {url} failed: {e}") from e

        if resp.status_code != 200:
            raise AirflowException(f"Avito token endpoint returned {resp.status_code}")

        data = resp.json()
        token = data.get("access_token")
        if not token:
            raise AirflowException("Avito token response carries no 'access_token'")
        return token

    def _get_token(self, client_id: str, client_secret: str) -> str:
        """Return the cached token, fetching a new one if necessary."""
        if self._token is None:
            self._token = self._fetch_token(client_id, client_secret)
        return self._token

    def _make_request(
        self, token: str, offset: int, datetime_from: str, *, after_refresh: bool = False
    ) -> dict:
        """POST to callsByTime, retrying what a repeat can fix and refusing what it cannot.

        A 429 or a 5xx is retried, and so is a retryable error code inside an
        HTTP-200 body; ``_AvitoAuthError`` is raised for HTTP 401 and for an
        authorization code in that same body, so the caller runs one token
        refresh for either.

        An HTTP-200 body is asked two questions in order: does it carry an
        error, and is its ``calls`` the list it promises.  :func:`_find_error`
        answers the first one, knowing the three shapes Avito writes a refusal
        into; :func:`_classify_ok_body` answers the second.

        Only a body that answers the second question with a list of dicts —
        the empty list of a period without calls included — is returned to the
        caller.  Every other one raises ``AirflowException`` naming the
        ``payload_kind`` that describes it, so a zero the provider could not
        read is never handed on as a zero the API reported.

        The code that comes with the error decides the fate of the attempt.  A
        code from :data:`_AUTH_ERROR_CODES` raises ``_AvitoAuthError``, so the
        caller refreshes the token and retries exactly as it does for HTTP 401.
        A code from :data:`_FATAL_ERROR_CODES` raises ``AirflowException`` where
        it is read: the request itself is what the server refuses, and a repeat
        brings back the same answer.  Everything else — a known transient code,
        an unknown code, no code at all — is retried while attempts remain, and
        raises ``AirflowException`` on the last one.  An unknown code counts as
        transient by default: the price of guessing wrong is lost minutes, not
        lost data.

        The pause before a retry is chosen by the answer.  A 429 and an error in
        an HTTP-200 body both wait out the rate-limit window
        (:data:`_RATE_LIMIT_DELAY`): a 200 means the request reached the backend
        and spent the quota.  Every other retryable status walks the short
        backoff ladder :data:`_BACKOFF_DELAYS` — a real 5xx is a refusal from
        the layer in front of the business logic, where the quota counter is
        most likely untouched.  The attempt count is the same for every answer
        and comes from the length of that ladder, so shortening it cuts the
        retries on 429 and on an error in the body as well.

        ``after_refresh`` tells the event which call of the auth cycle this is:
        the caller sets it on the retry that follows a token refresh.  Each call
        keeps its own retry count and a refusal can land on any attempt of
        either, so this flag is what keeps the two apart in Loki.  It describes the
        call, not its result, and never touches control flow.

        Every attempt that did not bring a page back leaves one line in the task
        log, the last one included, so that a minute of waiting reads as a
        chronicle rather than as a silence.  The line carries parsed fields
        only — see :func:`_attempt_reason`.

        Every attempt emits exactly one diagnostic event to ``self._loki`` when
        a client is configured. The event carries how the attempt went, the
        request as it went out with the bearer token masked, and — whenever
        :func:`_event_level` rates the answer as anything but ``info`` — the raw
        response body, bounded and with the token cut out. It never affects
        control flow: emission lives in ``finally`` and the push is contracted
        to absorb every diagnostics failure.

        The event's ``account_id`` is ``self._resolved_account_id`` — the value
        the most recent ``get_calls`` resolved. A direct call to this method
        reports ``None`` there, which is acceptable for a diagnostic field and
        keeps the request path free of a connection read that can raise.
        """
        # `Content-Type` is spelled out here so that this dict names every
        # header the provider chooses, and the event's copy of it names them
        # all too; the connection headers `requests` adds are outside it.
        headers = {
            "Authorization": f"Bearer {token}",
            "X-Source": "airflow-provider-avito",
            "Content-Type": "application/json",
        }
        body = {
            "dateTimeFrom": datetime_from,
            "limit": _PAGE_LIMIT,
            "offset": offset,
        }
        max_attempts = len(_BACKOFF_DELAYS) + 1

        for attempt in range(max_attempts):
            event = _new_event(
                offset=offset,
                datetime_from=datetime_from,
                attempt=attempt + 1,
                max_attempts=max_attempts,
                after_refresh=after_refresh,
                account_id=self._resolved_account_id,
            )
            # The request as it goes out, the bearer token reduced to a mask:
            # reading the event tells which token made the call and lets the
            # request be replayed once a live token is substituted in.  Both
            # are copies — `headers` and `body` are built once and shared by
            # every attempt of this page, and an event holds only its own.
            event["request_headers"] = {
                **headers,
                "Authorization": f"Bearer {_mask_token(token)}",
            }
            event["request_body"] = dict(body)
            started = time.monotonic()
            # Set where a pause follows: a non-final retryable status, and a
            # non-final retryable error code inside an HTTP-200 body.
            retry_delay: float | None = None
            # One spelling of "nothing follows this one", read by every branch
            # that has a repeat to offer.
            last_attempt = attempt == max_attempts - 1
            # Per attempt, so that a network failure reports the absence of a
            # response instead of the body the previous attempt received.
            resp: requests.Response | None = None
            try:
                try:
                    resp = requests.post(_CALLS_URL, json=body, headers=headers, timeout=30)
                except requests.RequestException as e:
                    _stamp_duration(event, started)
                    event["outcome"] = "network_error"
                    _record_exception(event, e)
                    raise AirflowException(f"Request to {_CALLS_URL} failed: {e}") from e

                _stamp_duration(event, started)
                event["http_status"] = resp.status_code

                # One chain, not a run of separate `if`s: the 200 branch has a
                # path that neither returns nor raises — it names a pause and
                # leaves for `time.sleep` at the foot of the loop. A separate
                # `if` for each status would carry that path on into the checks
                # below, where 200 belongs to no status set, and the last
                # `else` would relabel the attempt `http_error` and raise.
                if resp.status_code == 200:
                    try:
                        data = resp.json()
                    except ValueError as e:  # JSONDecodeError subclasses ValueError
                        event["outcome"] = "invalid_json"
                        event["exception_message"] = _decoder_position(e)
                        raise  # bare re-raise: the caller sees the same exception

                    calls_shape_ok = _classify_ok_body(event, data)

                    error = _find_error(data)
                    if error is not None:
                        # The code decides the fate of the attempt, and it is read
                        # from the value `_summarize_error` returns; the event gets
                        # a copy of the same pair. Control flow that read
                        # `event[...]` would make the diagnostics schema part of
                        # the export's behaviour.
                        code, message = _summarize_error(error)
                        event["error_code"], event["error_message"] = code, message
                        if code in _AUTH_ERROR_CODES:
                            event["outcome"] = "auth_error"
                            raise _AvitoAuthError(
                                "Avito API refused authorization: "
                                f"{_describe_error(code, message)}"
                            )
                        event["outcome"] = "api_error"
                        if code in _FATAL_ERROR_CODES or last_attempt:
                            raise AirflowException(
                                "Avito API returned HTTP-200 with error: "
                                f"{_describe_error(code, message)}"
                            )
                        # An error in a 200 means the request reached the
                        # backend and spent the quota, so the wait is the
                        # rate-limit window rather than a rung of the ladder.
                        retry_delay = _RATE_LIMIT_DELAY
                    elif not calls_shape_ok:
                        # No `calls` list of dicts was recognised, so there is
                        # no page to hand on. Ending the attempt here is what
                        # keeps a zero from an unreadable answer apart from the
                        # zero of a period without calls.
                        raise AirflowException(
                            "Avito API returned HTTP-200 with "
                            f"{_describe_unreadable_body(event)}"
                        )
                    else:
                        return data

                elif resp.status_code == 401:
                    event["outcome"] = "auth_error"
                    _stamp_response_error(event, resp)
                    raise _AvitoAuthError("Avito API returned 401 Unauthorized")

                elif resp.status_code in _RETRY_STATUSES:
                    rate_limited = resp.status_code == 429
                    if rate_limited:
                        _record_rate_limit(event, resp)
                    event["outcome"] = "retryable_error"
                    if last_attempt:
                        raise AirflowException(
                            f"Avito API returned {resp.status_code} for {_CALLS_URL} "
                            f"(attempt {attempt + 1})"
                        )
                    retry_delay = _RATE_LIMIT_DELAY if rate_limited else _BACKOFF_DELAYS[attempt]
                else:
                    event["outcome"] = "http_error"
                    _stamp_response_error(event, resp)
                    message = f"Avito API error {resp.status_code} for {_CALLS_URL}"
                    code, error_message = event["error_code"], event["error_message"]
                    if code is not None or error_message:
                        message = f"{message}: {_describe_error(code, error_message)}"
                    raise AirflowException(message)
            except BaseException as e:
                # Safety net: record what escaped, then let the original exception
                # through untouched — type, message and traceback are the caller's
                # contract. `BaseException` so that an interrupted attempt is
                # classified too: the push in `finally` runs for those as well, and
                # `outcome` must never reach Loki as the placeholder "unknown".
                _record_exception(event, e)
                if event["outcome"] == _OUTCOME_UNKNOWN:
                    event["outcome"] = "unexpected_error"
                raise
            finally:
                # An interruption on its way out means the task is being
                # stopped, with the alarm or signal behind it firing once:
                # pushing here would hold the stop for the length of a push, so
                # the attempt a stop cut short goes unreported, deliberately —
                # the reason for it is in the Airflow task log.
                in_flight = sys.exc_info()[1]
                reportable = in_flight is None or isinstance(in_flight, Exception)
                if reportable:
                    try:
                        if event["outcome"] != "success":
                            # The task log gets the chronicle of the page: one
                            # line per attempt that did not bring a page back,
                            # whether a pause follows it or the exception in
                            # flight ends the export.
                            _log_attempt(event, retry_delay)
                        if self._loki is not None:
                            _emit_event(self._loki, event, resp, token)
                    except Exception as diag_error:
                        # Defense in depth: a raise here would replace the exception
                        # in flight, so everything reporting does — reading the
                        # body and wording the line included — is covered. The
                        # type, not the text or a
                        # traceback: an unexpected failure can carry the
                        # environment's proxy URL, credentials included.
                        # Task-control interruptions derive from BaseException and
                        # travel on (see CONTEXT.md).
                        log.debug(
                            "Diagnostics raised %s; the event is dropped",
                            type(diag_error).__name__,
                        )

            # Reached only where an attempt named a pause — a non-final
            # retryable status or a non-final retryable code in a 200 body. The
            # event is already pushed, so a Loki outage never delays its
            # visibility.
            time.sleep(retry_delay)

    # ------------------------------------------------------------------
    # Status mapping
    # ------------------------------------------------------------------

    _STATUS_MAP: dict[int, str] = {
        0: "Целевой",
        1: "На модерации",
        2: "Целевой после модерации",
        3: "Нецелевой после модерации",
    }

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _ensure_credentials(self) -> tuple[str, str]:
        """Return cached ``(client_id, client_secret)``, reading the connection once.

        Lazy-init: ``_get_credentials`` is invoked at most once per hook
        instance, caching the result for repeated ``_request_calls_page`` calls.
        """
        if self._credentials is None:
            self._credentials = self._get_credentials()
        return self._credentials

    def _resolve_account_id(self) -> str | None:
        """Return the account id (the cabinet's business identifier), or ``None``.

        In the multi-account form (``self.account_id`` set) this returns that
        selector value without reading the connection. In the single form
        (``account_id`` is ``None``) it reads the connection and returns
        ``conn.login or None``.

        Error policy: no try/except — a failure reading the connection
        propagates and aborts the export (a silent ``None`` would mask lost
        provenance).  ``login`` feeds ``account_id`` only; it never
        participates in authentication.
        """
        if self.account_id is not None:
            return self.account_id
        conn = self.get_connection(self.avito_conn_id)
        return conn.login or None

    def _map_record(self, raw: dict, account_id: str | None) -> dict:
        """Map a raw CallV2 dict to the canonical 18-field output dict.

        ``account_id`` is a required argument (no default) and becomes the
        first key of the returned dict; it identifies the Avito cabinet the
        record belongs to (its business id). The caller (``get_calls``)
        resolves it once per invocation.
        """
        price: int | None = raw.get("price")
        price_rub: float | None = (price / 100) if price is not None else None
        start_time: str | None = raw.get("startTime")
        date: str | None = start_time[:10] if start_time else None
        status_id: int | None = raw.get("statusId")
        if status_id is not None:
            status: str = self._STATUS_MAP.get(status_id, f"unknown_{status_id}")
        else:
            status = None  # type: ignore[assignment]
        raw_id = raw.get("id")
        raw_item_id = raw.get("itemId")
        return {
            "account_id": account_id,
            "id": str(raw_id) if raw_id is not None else None,
            "buyer_phone": raw.get("buyerPhone"),
            "seller_phone": raw.get("sellerPhone"),
            "virtual_phone": raw.get("virtualPhone"),
            "create_time": raw.get("createTime"),
            "start_time": start_time,
            "date": date,
            "duration": raw.get("duration"),
            "waiting_duration": raw.get("waitingDuration"),
            "price": price,
            "price_rub": price_rub,
            "status_id": status_id,
            "status": status,
            "item_id": str(raw_item_id) if raw_item_id is not None else None,
            "group_title": raw.get("groupTitle"),
            "is_arbitrage_available": raw.get("isArbitrageAvailable"),
            "record_url": raw.get("recordUrl"),
        }

    def _request_calls_page(self, offset: int, datetime_from: str) -> dict:
        """Fetch one page from callsByTime, owning the full auth-lifecycle.

        Obtains the cached credentials via ``_ensure_credentials`` (delegating
        the single connection read and its caching to that helper).  Caches the
        OAuth token via ``_get_token``.

        On a refused authorization (``_AvitoAuthError``): resets ``self._token``,
        fetches a fresh token, and retries the request exactly once.  If the
        retry is refused too an ``AirflowException`` is raised.  The retry
        carries ``after_refresh=True``, which is what tells a refusal that fixes
        itself apart from one that means access is gone.

        Two answers start this cycle: HTTP 401, and an authorization code in the
        body of an HTTP-200 answer (:data:`_AUTH_ERROR_CODES`).  The retry
        follows the refresh immediately, without a pause: the quota may well
        have been spent, and the ``429`` that says so has a pause of its own,
        which is cheaper than holding every refresh for a minute that may buy
        nothing.
        """
        client_id, client_secret = self._ensure_credentials()

        token = self._get_token(client_id, client_secret)
        try:
            return self._make_request(token, offset, datetime_from)
        except _AvitoAuthError:
            self._token = None
            new_token = self._get_token(client_id, client_secret)
            try:
                return self._make_request(new_token, offset, datetime_from, after_refresh=True)
            except _AvitoAuthError as e:
                self._token = None  # ensure next invocation fetches fresh
                # No transport status is named: the refusal reaches here both
                # from HTTP 401 and from an authorization code inside an
                # HTTP-200 body.  The status and the code are in the event and
                # in the line the attempt itself logs.
                raise AirflowException(
                    "Avito API refused authorization after token refresh"
                ) from e

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def get_calls(self, date_from: str, date_to: str) -> list[dict]:
        """Fetch all calls in [date_from, date_to] with pagination.

        date_from / date_to are ``YYYY-MM-DD`` strings. The method compares
        the ``date`` field (``startTime[:10]``) of each record against this
        range.

        A pause of one minute plus a small margin — the endpoint's rate-limit
        window, which allows one request a minute — follows every full page. A
        short page is followed by one more request, the one confirming
        pagination is over, and that one is issued without a pause.

        Auth-lifecycle (credential caching, the token refresh a refused
        authorization starts) is fully delegated to
        :meth:`_request_calls_page`.

        The account_id (the cabinet's business id) is resolved once via
        :meth:`_resolve_account_id` before the loop and stamped onto every
        record.
        """
        account_id = self._resolve_account_id()
        self._resolved_account_id = account_id  # the value diagnostic events report
        datetime_from = date_from + "T00:00:00+03:00"
        limit = _PAGE_LIMIT
        offset = 0
        result: list[dict] = []

        while True:
            data = self._request_calls_page(offset, datetime_from)

            # `_make_request` returns a body only once `_summarize_calls` has
            # read a `calls` list of dicts out of it, so the unwrapping here
            # repeats a step that has already succeeded.
            payload = _unwrap_payload(data)
            calls = payload["calls"]

            if not calls:
                break

            # Early-stop: if every record with a startTime is past date_to,
            # there is nothing more to collect (API returns in asc order).
            # Guard against pages where no record has startTime (avoids vacuous all([]) = True).
            timed = [c for c in calls if c.get("startTime")]
            if timed and all(c["startTime"][:10] > date_to for c in timed):
                break

            for raw in calls:
                record = self._map_record(raw, account_id)
                if record["date"] is not None and date_from <= record["date"] <= date_to:
                    result.append(record)

            offset += limit
            # A full page means the next one may hold records too, so hold the
            # rate-limit window before asking for it.
            if len(calls) >= limit:
                log.info(
                    "Avito callsByTime: full page collected, waiting %d s before offset=%d",
                    _RATE_LIMIT_DELAY,
                    offset,
                )
                time.sleep(_RATE_LIMIT_DELAY)

        log.info("Collected %d calls for %s — %s", len(result), date_from, date_to)
        return result

    def test_connection(self) -> tuple[bool, str]:
        """Verify the connection by fetching an OAuth2 token.

        Does NOT call callsByTime so it doesn't consume the rate-limit quota.
        """
        try:
            client_id, client_secret = self._get_credentials()
            self._fetch_token(client_id, client_secret)
            return True, "Successfully obtained Avito access token"
        except Exception as exc:
            return False, str(exc)
