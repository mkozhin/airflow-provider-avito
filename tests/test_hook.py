from __future__ import annotations

import copy
import json
import logging
from collections.abc import Callable
from contextlib import nullcontext, suppress
from datetime import datetime, timezone
from typing import NamedTuple
from unittest.mock import MagicMock, create_autospec, patch

import pytest
import requests
from airflow.exceptions import AirflowException, AirflowTaskTerminated, AirflowTaskTimeout
from airflow.models import Connection

from airflow_provider_avito.hooks.avito import (
    CALL_FIELDS,
    _AUTH_ERROR_CODES,
    _BODY_LIMIT,
    _CALLS_URL,
    _ERROR_CODE_MEANINGS,
    _FATAL_ERROR_CODES,
    _OUTCOME_UNKNOWN,
    _PAGE_LIMIT,
    _TOKEN_HEAD,
    _TOKEN_MIN_LENGTH,
    _TOKEN_REDACTED,
    _TOKEN_TAIL,
    _TRUNCATED_SUFFIX,
    Account,
    AvitoHook,
    _AvitoAuthError,
    _bounded_body,
    _bounded_header,
    _decoder_position,
    _describe_error_code,
    _event_level,
    _find_error,
    _mask_token,
    _record_exception,
    _summarize_calls,
    _summarize_error,
    _truncate,
    get_accounts,
    parse_connection,
)
from airflow_provider_avito.hooks.loki import LokiClient


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_hook(extra: dict | None = None, login: str | None = None) -> AvitoHook:
    hook = AvitoHook(avito_conn_id="avito_test")
    conn = Connection(
        conn_id="avito_test",
        conn_type="http",
        login=login,
        extra=json.dumps(extra or {"client_id": "cid", "client_secret": "csec"}),
    )
    hook.get_connection = MagicMock(return_value=conn)
    return hook


def _make_hook_with_token() -> AvitoHook:
    hook = _make_hook()
    hook._token = "tok"
    hook._get_credentials = MagicMock(return_value=("cid", "csec"))
    return hook


def _mock_response(
    status_code: int,
    json_data: object | None = None,
    headers: dict | None = None,
) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data if json_data is not None else {}
    resp.text = str(json_data)
    # The bytes a real response carries, so a body read gets a body.
    resp.content = resp.text.encode()
    resp.headers = headers or {}
    return resp


def _sleep_delays(mock_sleep: MagicMock) -> list:
    """The delay each ``time.sleep`` call was given, in order."""
    return [c.args[0] for c in mock_sleep.call_args_list]


class _HostileStr(str):
    """A ``str`` subclass whose every string operation raises.

    Stands for any object that passes an ``isinstance(..., str)`` gate while
    answering the operations behind it with code of its own.
    """

    def __bool__(self) -> bool:
        raise RuntimeError("nope")

    def __len__(self) -> int:
        raise RuntimeError("nope")

    def __getitem__(self, item) -> str:
        raise RuntimeError("nope")


def _sample_call(
    call_id: int = 1,
    start_time: str = "2026-06-09T10:00:00+03:00",
    status_id: int = 0,
    price: int = 500,
) -> dict:
    return {
        "id": call_id,
        "buyerPhone": "+79001234567",
        "sellerPhone": "+79007654321",
        "virtualPhone": "+74951234567",
        "createTime": "2026-06-09T09:50:00+03:00",
        "startTime": start_time,
        "duration": 120,
        "waitingDuration": 3.5,
        "price": price,
        "statusId": status_id,
        "itemId": 42,
        "groupTitle": "Group A",
        "isArbitrageAvailable": True,
        "recordUrl": "https://example.com/record/1",
    }


_AVITO_LOGGER = "airflow_provider_avito.hooks.avito"


def _attempt_lines(caplog) -> list[str]:
    """The lines unsuccessful attempts left in the task log, in order."""
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == _AVITO_LOGGER and r.levelno == logging.WARNING
    ]


def _body_error(code: object, message: object, **extra) -> dict:
    """The wrapped shape the endpoint writes a refusal into."""
    return {"result": {"error": {"code": code, "message": message, **extra}}}


# ---------------------------------------------------------------------------
# Test _get_credentials
# ---------------------------------------------------------------------------


class TestGetCredentials:
    def test_single_account(self):
        hook = _make_hook({"client_id": "X", "client_secret": "Y"})
        assert hook._get_credentials() == ("X", "Y")

    def test_multi_account(self):
        hook = AvitoHook(avito_conn_id="avito_test", account_id="acc1")
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {
                    "accounts": [
                        {"id": "acc1", "client_id": "c1", "client_secret": "s1"},
                        {"id": "acc2", "client_id": "c2", "client_secret": "s2"},
                    ]
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)
        assert hook._get_credentials() == ("c1", "s1")

    def test_account_not_found(self):
        hook = AvitoHook(avito_conn_id="avito_test", account_id="missing")
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {"accounts": [{"id": "acc1", "client_id": "c1", "client_secret": "s1"}]}
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)
        with pytest.raises(AirflowException, match="missing"):
            hook._get_credentials()

    def test_missing_fields(self):
        hook = _make_hook({"some_other_key": "value"})
        with pytest.raises(AirflowException, match="client_id"):
            hook._get_credentials()


# ---------------------------------------------------------------------------
# Test _fetch_token
# ---------------------------------------------------------------------------


class TestFetchToken:
    def test_success(self):
        hook = _make_hook()
        resp = _mock_response(200, {"access_token": "tok123"})
        with patch("requests.post", return_value=resp):
            token = hook._fetch_token("cid", "csec")
        assert token == "tok123"

    def test_non_200_raises(self):
        hook = _make_hook()
        resp = _mock_response(400, {})
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException, match="400"):
                hook._fetch_token("cid", "csec")


# ---------------------------------------------------------------------------
# Test _get_token caching
# ---------------------------------------------------------------------------


class TestGetTokenCached:
    def test_fetches_only_once(self):
        hook = _make_hook()
        resp = _mock_response(200, {"access_token": "tok"})
        with patch("requests.post", return_value=resp) as mock_post:
            hook._get_token("cid", "csec")
            hook._get_token("cid", "csec")
        assert mock_post.call_count == 1


# ---------------------------------------------------------------------------
# Test _make_request retry
# ---------------------------------------------------------------------------


class TestMakeRequestRetry:
    def test_retries_on_503(self):
        hook = _make_hook()
        fail = _mock_response(503)
        ok = _mock_response(200, {"calls": [], "error": None})
        with patch("requests.post", side_effect=[fail, fail, ok]):
            with patch("time.sleep"):
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == {"calls": [], "error": None}

    def test_embedded_error_raises(self):
        """A code no retry can change fails the attempt where it is read."""
        hook = _make_hook()
        resp = _mock_response(200, {"calls": [], "error": {"code": 1001, "message": "bad"}})
        with patch("requests.post", return_value=resp) as post:
            with pytest.raises(AirflowException, match="HTTP-200 with error"):
                hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert post.call_count == 1

    def test_a_transient_code_is_retried_until_the_attempts_run_out(self):
        """Code 1003 is a timeout inside Avito: worth repeating, then worth failing."""
        hook = _make_hook()
        resp = _mock_response(200, {"result": {"error": {"code": 1003, "message": "timeout"}}})
        with patch("requests.post", return_value=resp) as post:
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(AirflowException, match="HTTP-200 with error"):
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert post.call_count == 4
        # An error in a 200 spent the quota, so every pause is the window.
        assert _sleep_delays(mock_sleep) == [62, 62, 62]

    def test_a_transient_code_gives_way_to_the_page_that_follows_it(self):
        hook = _make_hook()
        failed = _mock_response(200, {"result": {"error": {"code": 1003, "message": "timeout"}}})
        page = {"calls": [_sample_call()]}
        with patch("requests.post", side_effect=[failed, _mock_response(200, page)]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == page
        assert _sleep_delays(mock_sleep) == [62]

    def test_an_unknown_code_is_retried_too(self):
        """A code the specification does not name costs minutes, not data."""
        hook = _make_hook()
        failed = _mock_response(200, {"error": {"code": 1099, "message": "who knows"}})
        page = {"calls": []}
        with patch("requests.post", side_effect=[failed, _mock_response(200, page)]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == page
        assert _sleep_delays(mock_sleep) == [62]

    def test_an_error_naming_neither_code_nor_message_is_retried_and_says_so(self):
        """An error object that describes itself with nothing is still a refusal."""
        hook = _make_hook()
        resp = _mock_response(200, {"error": {"code": None, "message": None}})
        with patch("requests.post", return_value=resp) as post:
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(AirflowException) as excinfo:
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert post.call_count == 4
        assert _sleep_delays(mock_sleep) == [62, 62, 62]
        assert str(excinfo.value) == (
            "Avito API returned HTTP-200 with error: no code and no message"
        )

    @pytest.mark.parametrize("code", [1000, 1001, 1004, 400, 404])
    def test_a_fatal_code_costs_no_pause_at_all(self, code):
        hook = _make_hook()
        resp = _mock_response(200, {"error": {"code": code, "message": "bad"}})
        with patch("requests.post", return_value=resp) as post:
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(AirflowException, match="HTTP-200 with error"):
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert post.call_count == 1
        mock_sleep.assert_not_called()

    def test_nonretryable_4xx_raises(self):
        hook = _make_hook()
        resp = _mock_response(400)
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")

    def test_all_retries_exhausted_raises(self):
        hook = _make_hook()
        fail = _mock_response(503)
        with patch("requests.post", side_effect=[fail, fail, fail, fail]):
            with patch("time.sleep"):
                with pytest.raises(
                    AirflowException, match=r"Avito API returned 503 for .*callsByTime \(attempt 4\)"
                ):
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")

    def test_retries_on_429(self):
        hook = _make_hook()
        fail = _mock_response(429)
        ok = _mock_response(200, {"calls": [], "error": None})
        with patch("requests.post", side_effect=[fail, fail, ok]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == {"calls": [], "error": None}
        # A 429 waits out the whole rate-limit window, twice over.
        assert _sleep_delays(mock_sleep) == [62, 62]

    @pytest.mark.parametrize(
        ("statuses", "expected"),
        [([429, 503], [62, 2]), ([503, 429], [1, 62])],
    )
    def test_mixed_status_delays(self, statuses, expected):
        """Each response picks its own pause: the window for 429, a rung for 5xx.

        The ladder is indexed by attempt number, so the rung a 5xx gets depends
        on where in the sequence it lands.
        """
        hook = _make_hook()
        ok = _mock_response(200, {"calls": [], "error": None})
        fails = [_mock_response(status) for status in statuses]
        with patch("requests.post", side_effect=fails + [ok]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == {"calls": [], "error": None}
        assert _sleep_delays(mock_sleep) == expected

    def test_a_body_error_and_a_5xx_each_keep_their_own_pause(self):
        """One budget of attempts, two rules for the wait: the window, then a rung.

        The ladder is indexed by attempt number, so the rung the 503 gets is the
        second one even though the pause before it came from the 200 branch.
        """
        hook = _make_hook()
        refused = _mock_response(200, {"result": {"error": {"code": 1003, "message": "t"}}})
        ok = _mock_response(200, {"calls": []})
        with patch("requests.post", side_effect=[refused, _mock_response(503), ok]):
            with patch("time.sleep") as mock_sleep:
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == {"calls": []}
        assert _sleep_delays(mock_sleep) == [62, 2]

    def test_all_retries_exhausted_on_429_raises(self):
        hook = _make_hook()
        fail = _mock_response(429)
        with patch("requests.post", side_effect=[fail] * 4) as mock_post:
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(
                    AirflowException, match=r"Avito API returned 429 for .*callsByTime \(attempt 4\)"
                ):
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert mock_post.call_count == 4
        # No pause after the final attempt — it raises instead.
        assert _sleep_delays(mock_sleep) == [62, 62, 62]

    def test_request_body_and_headers(self):
        hook = _make_hook()
        ok = _mock_response(200, {"calls": [], "error": None})
        datetime_from = "2026-06-09T00:00:00+03:00"
        with patch("requests.post", return_value=ok) as mock_post:
            hook._make_request("mytoken", 500, datetime_from)
        call_kwargs = mock_post.call_args
        assert call_kwargs.kwargs["json"] == {
            "dateTimeFrom": datetime_from,
            "limit": 1000,
            "offset": 500,
        }
        headers = call_kwargs.kwargs["headers"]
        assert headers["Authorization"] == "Bearer mytoken"
        assert headers["X-Source"] == "airflow-provider-avito"

    @pytest.mark.parametrize("status", [500, 502, 503, 504])
    def test_sleep_backoff_delays(self, status):
        """Every retryable status but 429 walks the short ladder."""
        hook = _make_hook()
        fails = [_mock_response(status)] * 3
        ok = _mock_response(200, {"calls": [], "error": None})
        with patch("requests.post", side_effect=fails + [ok]):
            with patch("time.sleep") as mock_sleep:
                hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert _sleep_delays(mock_sleep) == [1, 2, 4]


# ---------------------------------------------------------------------------
# Test _fetch_token request body
# ---------------------------------------------------------------------------


class TestFetchTokenBody:
    def test_sends_grant_type_client_credentials(self):
        hook = _make_hook()
        resp = _mock_response(200, {"access_token": "tok"})
        with patch("requests.post", return_value=resp) as mock_post:
            hook._fetch_token("my_client_id", "my_client_secret")
        data = mock_post.call_args.kwargs["data"]
        assert data["grant_type"] == "client_credentials"
        assert data["client_id"] == "my_client_id"
        assert data["client_secret"] == "my_client_secret"


# ---------------------------------------------------------------------------
# Test _map_record
# ---------------------------------------------------------------------------


class TestMapRecord:
    def test_call_fields_starts_with_account_id(self):
        assert CALL_FIELDS[0] == "account_id"
        assert len(CALL_FIELDS) == 18

    def test_full_record_18_fields(self):
        hook = _make_hook()
        raw = _sample_call()
        record = hook._map_record(raw, None)
        assert len(record) == 18
        assert record["account_id"] is None
        assert record["id"] == "1"
        assert record["buyer_phone"] == "+79001234567"
        assert record["seller_phone"] == "+79007654321"
        assert record["virtual_phone"] == "+74951234567"
        assert record["create_time"] == "2026-06-09T09:50:00+03:00"
        assert record["start_time"] == "2026-06-09T10:00:00+03:00"
        assert record["date"] == "2026-06-09"
        assert record["duration"] == 120
        assert record["waiting_duration"] == 3.5
        assert record["price"] == 500
        assert record["price_rub"] == 5.0
        assert record["status_id"] == 0
        assert record["status"] == "Целевой"
        assert record["item_id"] == "42"
        assert record["group_title"] == "Group A"
        assert record["is_arbitrage_available"] is True
        assert record["record_url"] == "https://example.com/record/1"

    def test_account_id_is_required_argument(self):
        """account_id has no default — locks the signature against a future
        silent-provenance regression (a dropped get_calls wiring)."""
        hook = _make_hook()
        with pytest.raises(TypeError):
            hook._map_record(_sample_call())

    def test_status_map_all_values(self):
        hook = _make_hook()
        expected = {
            0: "Целевой",
            1: "На модерации",
            2: "Целевой после модерации",
            3: "Нецелевой после модерации",
        }
        for status_id, label in expected.items():
            raw = _sample_call(status_id=status_id)
            record = hook._map_record(raw, None)
            assert record["status"] == label

    def test_unknown_status_id_fallback(self):
        hook = _make_hook()
        raw = _sample_call(status_id=99)
        record = hook._map_record(raw, None)
        assert record["status"] == "unknown_99"

    def test_missing_fields_no_exception(self):
        hook = _make_hook()
        record = hook._map_record({}, None)
        assert record["id"] is None
        assert record["price_rub"] is None
        assert record["date"] is None
        assert record["status"] is None


# ---------------------------------------------------------------------------
# Test _resolve_account_id
# ---------------------------------------------------------------------------


class TestResolveAccountId:
    def test_multi_form_returns_account_id_selector(self):
        """Multi-account form: account_id is the selector value; the connection
        is not read to resolve it."""
        hook = AvitoHook(avito_conn_id="avito_test", account_id="acc2")
        hook.get_connection = MagicMock(
            side_effect=AssertionError("connection must not be read in multi-form")
        )
        assert hook._resolve_account_id() == "acc2"

    def test_single_form_returns_login(self):
        """Single form: account_id is the connection's login."""
        hook = _make_hook(login="cabinet_login")
        assert hook._resolve_account_id() == "cabinet_login"

    def test_single_form_no_login_returns_none(self):
        """Single form without a login: account_id resolves to None."""
        hook = _make_hook()  # no login set
        assert hook._resolve_account_id() is None

    def test_connection_error_propagates(self):
        """Single form: get_connection raises → exception propagates (not None)."""
        from airflow.exceptions import AirflowNotFoundException

        hook = AvitoHook(avito_conn_id="avito_test")
        hook.get_connection = MagicMock(
            side_effect=AirflowNotFoundException("connection not found")
        )
        with pytest.raises(AirflowNotFoundException, match="not found"):
            hook._resolve_account_id()


# ---------------------------------------------------------------------------
# Test get_calls pagination
# ---------------------------------------------------------------------------


class TestGetCalls:
    def test_retry_and_pagination_pauses_add_up(self):
        """A page taken on the third attempt pays its retries and its own pause.

        Patches ``requests.post`` rather than ``_make_request``: the retry
        pauses this counts are taken inside the request, so the run has to go
        through it for them to happen at all.
        """
        hook = _make_hook_with_token()
        refused = _mock_response(429)
        full_page = _mock_response(
            200,
            {
                "calls": [
                    _sample_call(i, "2026-06-09T10:00:00+03:00") for i in range(_PAGE_LIMIT)
                ]
            },
        )
        last_page = _mock_response(200, {"calls": []})

        with patch("requests.post", side_effect=[refused, refused, full_page, last_page]):
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == _PAGE_LIMIT
        # Two retries of the first page, then the pause before the second one:
        # the pause between pages knows nothing of the retries before it.
        assert _sleep_delays(mock_sleep) == [62, 62, 62]

    def test_nested_result_format(self):
        """API returns {'result': {'calls': [...]}} — real Avito response structure."""
        hook = _make_hook_with_token()
        page1 = {"result": {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")]}}
        page2 = {"result": {"calls": []}}

        with patch.object(hook, "_make_request", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["id"] == "1"

    def test_single_page(self):
        hook = _make_hook_with_token()
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["id"] == "1"

    def test_pagination_two_pages(self):
        hook = _make_hook_with_token()
        calls_page1 = [_sample_call(i, "2026-06-09T10:00:00+03:00") for i in range(1000)]
        page1 = {"calls": calls_page1, "error": None}
        calls_page2 = [_sample_call(1001, "2026-06-09T11:00:00+03:00")]
        page2 = {"calls": calls_page2, "error": None}
        page3 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2, page3]):
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1001
        # Sleep only called between full pages (page1→page2), not after partial
        # page2, and it holds the whole rate-limit window.
        mock_sleep.assert_called_once_with(62)

    def test_early_stop_past_date_to(self):
        hook = _make_hook_with_token()
        # All calls are past date_to
        page1 = {
            "calls": [_sample_call(1, "2026-06-11T10:00:00+03:00")],
            "error": None,
        }

        with patch.object(hook, "_make_request", side_effect=[page1]):
            with patch("time.sleep") as mock_sleep:
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert result == []
        mock_sleep.assert_not_called()

    def test_filters_calls_outside_range(self):
        hook = _make_hook_with_token()
        page1 = {
            "calls": [
                _sample_call(1, "2026-06-08T10:00:00+03:00"),  # before range
                _sample_call(2, "2026-06-09T10:00:00+03:00"),  # in range
                _sample_call(3, "2026-06-10T10:00:00+03:00"),  # after range (not early stop since mixed)
            ],
            "error": None,
        }
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["id"] == "2"

    def test_multi_day_range(self):
        """Records on boundary dates included; records outside excluded; early-stop respected."""
        hook = _make_hook_with_token()
        page1 = {
            "calls": [
                _sample_call(1, "2026-06-07T23:59:00+03:00"),  # before range
                _sample_call(2, "2026-06-08T00:01:00+03:00"),  # boundary: first day
                _sample_call(3, "2026-06-09T12:00:00+03:00"),  # middle
                _sample_call(4, "2026-06-10T23:59:00+03:00"),  # boundary: last day
                _sample_call(5, "2026-06-11T00:01:00+03:00"),  # after range
            ],
            "error": None,
        }
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-08", "2026-06-10")

        assert len(result) == 3
        assert {r["id"] for r in result} == {"2", "3", "4"}

    def test_page_without_start_time_does_not_trigger_early_stop(self):
        """A page where no record has startTime must NOT cause early-break (vacuous truth guard)."""
        hook = _make_hook_with_token()
        # Page has records but none have startTime — must not early-break
        page1 = {"calls": [{"id": 1}, {"id": 2}], "error": None}
        page2 = {
            "calls": [_sample_call(3, "2026-06-09T10:00:00+03:00")],
            "error": None,
        }
        page3 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2, page3]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        # Record 3 (from page2) is in range; records 1 & 2 have date=None and must be excluded
        assert len(result) == 1
        assert result[0]["id"] == "3"

    def test_account_id_single_form_no_login_is_none(self):
        """Single form without login: account_id (first key) resolves to None."""
        hook = _make_hook_with_token()  # conn has no login
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_request_calls_page", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["account_id"] is None
        assert tuple(result[0].keys())[0] == "account_id"

    def test_account_id_from_single_form_login(self):
        """Single form: account_id resolved to the connection's login."""
        hook = _make_hook(login="single_login")
        hook._token = "tok"
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_request_calls_page", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert result[0]["account_id"] == "single_login"

    def test_account_id_from_multi_form_selector(self):
        """Multi-account form: account_id is the selector value and the first
        key of each record; resolution uses the selector (the connection is
        still read for the request's credentials)."""
        hook = AvitoHook(avito_conn_id="avito_test", account_id="acc2")
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {
                    "accounts": [
                        {"id": "acc1", "client_id": "c1", "client_secret": "s1"},
                        {"id": "acc2", "client_id": "c2", "client_secret": "s2"},
                    ]
                }
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)
        hook._token = "tok"
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["account_id"] == "acc2"
        assert tuple(result[0].keys())[0] == "account_id"

    def test_resolve_account_id_called_once(self):
        """_resolve_account_id is invoked exactly once per get_calls (not per record)."""
        hook = _make_hook_with_token()
        calls_page1 = [_sample_call(i, "2026-06-09T10:00:00+03:00") for i in range(1000)]
        page1 = {"calls": calls_page1, "error": None}
        page2 = {"calls": [_sample_call(1001, "2026-06-09T11:00:00+03:00")], "error": None}
        page3 = {"calls": [], "error": None}

        with patch.object(hook, "_resolve_account_id", return_value="acc1") as mock_resolve:
            with patch.object(hook, "_request_calls_page", side_effect=[page1, page2, page3]):
                with patch("time.sleep"):
                    result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1001
        assert all(r["account_id"] == "acc1" for r in result)
        mock_resolve.assert_called_once()

    def test_connection_error_aborts_get_calls(self):
        """A credential-resolution failure propagates out of get_calls and no
        network request is issued.

        In the single form the abort now happens when ``_request_calls_page``
        reads the credentials (``_resolve_account_id`` itself only needs
        ``login``); the resolve-level abort path is covered separately by
        ``test_resolve_account_id_error_aborts_get_calls``.
        """
        from airflow.exceptions import AirflowNotFoundException

        hook = _make_hook_with_token()
        hook._get_credentials = MagicMock(
            side_effect=AirflowNotFoundException("connection not found")
        )
        with patch.object(hook, "_make_request") as mock_request:
            with pytest.raises(AirflowNotFoundException, match="not found"):
                hook.get_calls("2026-06-09", "2026-06-09")
        mock_request.assert_not_called()

    def test_resolve_account_id_error_aborts_get_calls(self):
        """Single form: get_connection raising inside _resolve_account_id
        propagates out of get_calls before any network request is issued."""
        from airflow.exceptions import AirflowNotFoundException

        hook = AvitoHook(avito_conn_id="avito_test")  # single form (no account_id)
        hook.get_connection = MagicMock(
            side_effect=AirflowNotFoundException("connection not found")
        )
        with patch.object(hook, "_make_request") as mock_request:
            with pytest.raises(AirflowNotFoundException, match="not found"):
                hook.get_calls("2026-06-09", "2026-06-09")
        mock_request.assert_not_called()


# ---------------------------------------------------------------------------
# Test _request_calls_page auth-lifecycle
# ---------------------------------------------------------------------------


class TestRequestCallsPage:
    def test_token_refresh_doubles_rate_limit_budget(self):
        """Each call of the auth cycle carries its own budget of 429 pauses.

        Patches ``requests.post`` rather than ``_make_request``: the budget is
        spent inside the request, so the statuses have to reach it.
        """
        hook = _make_hook_with_token()
        hook._fetch_token = MagicMock(return_value="new_tok")
        refused = _mock_response(429)
        # The first call has to survive to the 401: exhausting its attempts on
        # 429 would raise there and never reach the refresh.
        responses = [refused, refused, refused, _mock_response(401)] + [refused] * 4

        with patch("requests.post", side_effect=responses) as mock_post:
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(
                    AirflowException,
                    match=r"Avito API returned 429 for .*callsByTime \(attempt 4\)",
                ):
                    hook._request_calls_page(0, "2026-06-09T00:00:00+03:00")

        assert mock_post.call_count == 8
        assert _sleep_delays(mock_sleep) == [62] * 6

    def test_token_refresh_on_401(self):
        """On first 401, resets token, fetches fresh one, retries — succeeds."""
        from airflow_provider_avito.hooks.avito import _AvitoAuthError

        hook = _make_hook_with_token()
        hook._fetch_token = MagicMock(return_value="new_tok")

        ok_page = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}

        with patch.object(
            hook, "_make_request", side_effect=[_AvitoAuthError("401"), ok_page]
        ):
            result = hook._request_calls_page(0, "2026-06-09T00:00:00+03:00")

        assert result == ok_page
        assert hook._token == "new_tok"
        hook._fetch_token.assert_called_once_with("cid", "csec")

    def test_token_refresh_second_error_raises(self):
        """If the retry also returns 401, an AirflowException is raised."""
        from airflow_provider_avito.hooks.avito import _AvitoAuthError

        hook = _make_hook_with_token()
        hook._fetch_token = MagicMock(return_value="new_tok")

        with patch.object(
            hook,
            "_make_request",
            side_effect=[_AvitoAuthError("401"), _AvitoAuthError("401 again")],
        ):
            with pytest.raises(AirflowException, match="after token refresh"):
                hook._request_calls_page(0, "2026-06-09T00:00:00+03:00")

    def test_credentials_fetched_once_per_instance(self):
        """Repeated _request_calls_page calls share the credential cache."""
        hook = _make_hook_with_token()

        ok_page = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", return_value=ok_page):
            hook._request_calls_page(0, "2026-06-09T00:00:00+03:00")
            hook._request_calls_page(1000, "2026-06-09T00:00:00+03:00")
            hook._request_calls_page(2000, "2026-06-09T00:00:00+03:00")

        hook._get_credentials.assert_called_once()


# ---------------------------------------------------------------------------
# Test test_connection
# ---------------------------------------------------------------------------


class TestTestConnection:
    def test_success(self):
        hook = _make_hook()
        with patch.object(hook, "_get_credentials", return_value=("cid", "csec")):
            with patch.object(hook, "_fetch_token", return_value="tok"):
                ok, msg = hook.test_connection()
        assert ok is True
        assert "token" in msg.lower()

    def test_failure(self):
        hook = _make_hook()
        with patch.object(hook, "_get_credentials", side_effect=AirflowException("no creds")):
            ok, msg = hook.test_connection()
        assert ok is False
        assert "no creds" in msg


# ---------------------------------------------------------------------------
# Test get_accounts
# ---------------------------------------------------------------------------


class TestGetAccounts:
    def test_returns_accounts(self):
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {
                    "accounts": [
                        {"id": "a1", "client_id": "c1", "client_secret": "s1"},
                        {"id": "a2", "client_id": "c2", "client_secret": "s2"},
                    ]
                }
            ),
        )
        with patch("airflow.hooks.base.BaseHook.get_connection", return_value=conn):
            result = get_accounts("avito_test")
        assert len(result) == 2
        assert result[0].id == "a1"

    def test_deduplicates_sanitized_ids(self):
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {"accounts": [{"id": "a.b"}, {"id": "a/b"}]}
            ),
        )
        with patch("airflow.hooks.base.BaseHook.get_connection", return_value=conn):
            result = get_accounts("avito_test")
        assert len(result) == 1
        assert result[0].id == "a_b"

    def test_returns_empty_on_error(self):
        from airflow.exceptions import AirflowNotFoundException

        with patch(
            "airflow.hooks.base.BaseHook.get_connection",
            side_effect=AirflowNotFoundException("not found"),
        ):
            result = get_accounts("nonexistent")
        assert result == []

    def test_single_form_returns_empty_list(self):
        """get_accounts for single-form extra returns [] (single entry not exposed)."""
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps({"client_id": "cid", "client_secret": "csec"}),
        )
        with patch("airflow.hooks.base.BaseHook.get_connection", return_value=conn):
            result = get_accounts("avito_test")
        assert result == []

    def test_malform_non_dict_entry(self):
        """Non-dict entries in accounts are skipped; get_accounts returns []."""
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps({"accounts": ["not-a-dict", 42]}),
        )
        with patch("airflow.hooks.base.BaseHook.get_connection", return_value=conn):
            result = get_accounts("avito_test")
        assert result == []


# ---------------------------------------------------------------------------
# Test parse_connection
# ---------------------------------------------------------------------------


class TestParseConnection:
    def test_single_form(self):
        """Top-level client_id/client_secret → single; accounts list is empty."""
        config = parse_connection({"client_id": "cid", "client_secret": "csec"})
        assert config.accounts == []
        assert config.single is not None
        assert config.single.id is None
        assert config.single.client_id == "cid"
        assert config.single.client_secret == "csec"

    def test_multi_form(self):
        """Multi-account form populates accounts list."""
        extra = {
            "accounts": [
                {"id": "acc1", "client_id": "c1", "client_secret": "s1"},
                {"id": "acc2", "client_id": "c2", "client_secret": "s2"},
            ]
        }
        config = parse_connection(extra)
        assert len(config.accounts) == 2
        assert config.accounts[0].id == "acc1"
        assert config.accounts[0].client_id == "c1"
        assert config.accounts[1].id == "acc2"
        assert config.single is None

    def test_entry_without_id_skipped(self):
        """Entry missing 'id' key is skipped; valid entries remain."""
        extra = {
            "accounts": [
                {"client_id": "c1", "client_secret": "s1"},  # no id
                {"id": "acc2", "client_id": "c2", "client_secret": "s2"},
            ]
        }
        config = parse_connection(extra)
        assert len(config.accounts) == 1
        assert config.accounts[0].id == "acc2"

    def test_dedup_by_sanitized_id(self):
        """Two entries that map to the same sanitized id: first kept, second dropped."""
        extra = {
            "accounts": [
                {"id": "a.b", "client_id": "c1", "client_secret": "s1"},
                {"id": "a/b", "client_id": "c2", "client_secret": "s2"},
            ]
        }
        config = parse_connection(extra)
        assert len(config.accounts) == 1
        assert config.accounts[0].id == "a_b"
        assert config.accounts[0].client_id == "c1"

    def test_account_without_secrets_included(self):
        """Entry with id but no secrets is kept in accounts (policy belongs to caller)."""
        extra = {"accounts": [{"id": "acc1"}]}
        config = parse_connection(extra)
        assert len(config.accounts) == 1
        assert config.accounts[0].id == "acc1"
        assert config.accounts[0].client_id is None
        assert config.accounts[0].client_secret is None

    def test_empty_extra(self):
        """Empty extra dict → empty accounts and no single."""
        config = parse_connection({})
        assert config.accounts == []
        assert config.single is None

    def test_id_sanitization(self):
        """Special chars in id are replaced with underscore."""
        extra = {"accounts": [{"id": "a.b.c", "client_id": "c1", "client_secret": "s1"}]}
        config = parse_connection(extra)
        assert config.accounts[0].id == "a_b_c"

    def test_non_dict_entry_skipped(self):
        """Non-dict entries in accounts list are skipped without raising."""
        extra = {"accounts": ["bad-entry", 42, None, {"id": "ok", "client_id": "c", "client_secret": "s"}]}
        config = parse_connection(extra)
        assert len(config.accounts) == 1
        assert config.accounts[0].id == "ok"

    def test_entry_with_id_none_skipped(self):
        """Entry with key 'id' present but value None is skipped; accounts list is empty."""
        extra = {"accounts": [{"id": None, "client_id": "c", "client_secret": "s"}]}
        config = parse_connection(extra)
        assert config.accounts == []

    def test_entry_with_non_string_id_skipped(self):
        """Entry with a non-string 'id' (e.g. integer) is skipped without raising."""
        extra = {"accounts": [{"id": 123, "client_id": "c", "client_secret": "s"}]}
        config = parse_connection(extra)
        assert config.accounts == []

    def test_non_list_accounts_field_ignored(self):
        """A truthy non-list 'accounts' value (e.g. int) is treated as absent — no TypeError."""
        config = parse_connection({"accounts": 42})
        assert config.accounts == []
        config2 = parse_connection({"accounts": True})
        assert config2.accounts == []


# ---------------------------------------------------------------------------
# Test _get_credentials sanitization regression
# ---------------------------------------------------------------------------


class TestGetCredentialsSanitization:
    def test_sanitized_id_matches_sanitized_account_id(self):
        """account_id='a_b' (already sanitized) matches entry with id='a.b'."""
        hook = AvitoHook(avito_conn_id="avito_test", account_id="a_b")
        conn = Connection(
            conn_id="avito_test",
            conn_type="http",
            extra=json.dumps(
                {"accounts": [{"id": "a.b", "client_id": "c1", "client_secret": "s1"}]}
            ),
        )
        hook.get_connection = MagicMock(return_value=conn)
        assert hook._get_credentials() == ("c1", "s1")


# ---------------------------------------------------------------------------
# Test _summarize_calls (its `shape_ok` decides whether the export goes on)
# ---------------------------------------------------------------------------


class TestSummarizeCalls:
    def test_flat_shape_with_one_record(self):
        assert _summarize_calls({"calls": [{"id": 1}]}) == (1, True, "dict")

    def test_result_wrapped_empty_page(self):
        assert _summarize_calls({"result": {"calls": []}}) == (0, True, "dict")

    def test_missing_calls_key(self):
        assert _summarize_calls({"result": {}}) == (None, False, "calls_absent")
        assert _summarize_calls({}) == (None, False, "calls_absent")

    def test_empty_calls_value_is_a_key_that_is_there(self):
        """A falsy `calls` is a present key, so the label stays `dict`.

        Such a body carries no list of records either, so the attempt ends on
        it and it never reaches `get_calls`; the label says which of the two
        ways the shape failed, not what happens next.
        """
        assert _summarize_calls({"calls": None}) == (None, False, "dict")
        assert _summarize_calls({"calls": ""}) == (None, False, "dict")
        assert _summarize_calls({"calls": {}}) == (None, False, "dict")
        assert _summarize_calls({"calls": 0}) == (None, False, "dict")

    def test_an_absent_calls_key_is_told_from_a_falsy_one(self):
        """Two bodies, both unreadable, distinguished by which half failed."""
        assert _summarize_calls({})[2] == "calls_absent"
        assert _summarize_calls({"calls": None})[2] == "dict"

    def test_non_empty_calls_that_is_not_a_list(self):
        """get_calls keeps such a value and fails on its elements — its own label."""
        assert _summarize_calls({"calls": "abc"}) == (None, False, "calls_non_list")
        assert _summarize_calls({"calls": {"a": 1}}) == (None, False, "calls_non_list")
        assert _summarize_calls({"calls": 5}) == (None, False, "calls_non_list")
        assert _summarize_calls({"result": {"calls": "ab"}}) == (
            None,
            False,
            "calls_non_list",
        )

    def test_result_is_not_a_dict(self):
        assert _summarize_calls({"result": None}) == (None, False, "result_non_dict")
        assert _summarize_calls({"result": []}) == (None, False, "result_non_dict")
        assert _summarize_calls({"result": "x"}) == (None, False, "result_non_dict")

    def test_body_is_not_a_dict(self):
        assert _summarize_calls([]) == (None, False, "non_dict")
        assert _summarize_calls("string body") == (None, False, "non_dict")
        assert _summarize_calls(None) == (None, False, "non_dict")

    def test_non_dict_elements_are_counted_but_shape_is_not_ok(self):
        assert _summarize_calls({"calls": [None]}) == (1, False, "dict")
        assert _summarize_calls({"calls": ["x"]}) == (1, False, "dict")
        assert _summarize_calls({"calls": [{"id": 1}, "x"]}) == (2, False, "dict")

    def test_payload_kind_is_a_bounded_label(self):
        """payload_kind is one of five constants, never derived from the body."""
        bodies = [
            {"calls": [{"id": 1}]},
            {"result": {"calls": []}},
            {"result": {}},
            {"calls": None},
            {"calls": "leaked-value"},
            {"result": {"calls": {"leaked-key": 1}}},
            {"result": None},
            {"result": []},
            {"result": "leaked-value"},
            [],
            "leaked-value",
            None,
            42,
            {"calls": ["leaked-value"]},
        ]
        kinds = {_summarize_calls(body)[2] for body in bodies}
        assert kinds <= {
            "dict",
            "calls_absent",
            "calls_non_list",
            "result_non_dict",
            "non_dict",
        }

    def test_never_raises_on_odd_values(self):
        class Weird:
            def __eq__(self, other):
                raise RuntimeError("boom")

        class Unbooleanable:
            def __bool__(self):
                raise RuntimeError("boom")

        assert _summarize_calls({"calls": [Weird()]}) == (1, False, "dict")
        assert _summarize_calls(Weird()) == (None, False, "non_dict")
        # get_calls raises on such a value too, so it belongs to the loud label.
        assert _summarize_calls({"calls": Unbooleanable()}) == (None, False, "calls_non_list")

    def test_a_container_that_answers_with_code_of_its_own_is_unreadable(self):
        """The answer steers the export, so the guarantee covers the body itself."""

        class HostileLen(list):
            def __len__(self):
                raise RuntimeError("boom")

        assert _summarize_calls(_HostileGetDict(calls=[])) == (None, False, "non_dict")
        assert _summarize_calls({"calls": HostileLen()}) == (None, False, "non_dict")
        assert _summarize_calls({"result": {_HostileKey(): 1}}) == (None, False, "non_dict")


# ---------------------------------------------------------------------------
# Test _mask_token
# ---------------------------------------------------------------------------


class TestMaskToken:
    def test_long_token_keeps_both_ends(self):
        result = _mask_token("eyJhbGciOiJIUzI1NiJ9c4f2")

        assert result == "eyJhbG…c4f2"

    def test_a_token_as_long_as_the_two_ends_is_replaced_whole(self):
        token = "a" * (_TOKEN_HEAD + _TOKEN_TAIL)

        assert _mask_token(token) == "***"

    def test_a_token_the_mask_would_almost_spell_out_is_replaced_whole(self):
        """One character longer than the mask is not a masked token."""
        token = "a" * (_TOKEN_HEAD + _TOKEN_TAIL + 1)

        assert _mask_token(token) == "***"

    def test_the_shortest_described_token_hides_as_much_as_it_shows(self):
        token = "abcdef" + "0123456789" + "wxyz"
        assert len(token) == _TOKEN_MIN_LENGTH

        result = _mask_token(token)

        assert result == "abcdef…wxyz"
        assert "0123456789" not in result

    def test_a_shorter_token_is_replaced_whole(self):
        assert _mask_token("short") == "***"

    def test_empty_string_is_replaced_whole(self):
        assert _mask_token("") == "***"

    @pytest.mark.parametrize("value", [None, 12345678901234, ["tok"], b"token-bytes-here"])
    def test_a_non_str_value_is_replaced_whole(self, value):
        assert _mask_token(value) == "***"

    def test_a_value_whose_rendering_raises_is_replaced_whole(self):
        """The type is read off the class; the value's own methods stay uncalled."""

        class Hostile:
            def __str__(self) -> str:
                raise RuntimeError("nope")

            def __len__(self) -> int:
                raise RuntimeError("nope")

        assert _mask_token(Hostile()) == "***"

    def test_a_str_subclass_is_replaced_whole(self):
        """Only exactly ``str`` is described — a subclass owns length and slicing."""
        assert _mask_token(_HostileStr("eyJhbGciOiJIUzI1NiJ9c4f2")) == "***"

    def test_the_middle_of_the_token_is_gone(self):
        token = "eyJhbG" + "MIDDLE-OF-THE-SECRET" + "c4f2"

        result = _mask_token(token)

        assert "MIDDLE-OF-THE-SECRET" not in result
        assert token not in result
        assert len(result) == _TOKEN_HEAD + 1 + _TOKEN_TAIL


# ---------------------------------------------------------------------------
# Test _truncate
# ---------------------------------------------------------------------------


class TestTruncate:
    def test_short_string_is_unchanged(self):
        assert _truncate("short") == "short"

    def test_string_exactly_at_limit_is_unchanged(self):
        value = "x" * 300
        assert _truncate(value) == value

    def test_long_string_is_truncated_within_the_limit(self):
        result = _truncate("x" * 500)
        assert len(result) == 300
        assert result.endswith("…")

    def test_header_limit(self):
        result = _truncate("y" * 100, limit=32)
        assert len(result) == 32
        assert result == "y" * 31 + "…"

    def test_value_one_over_the_limit(self):
        result = _truncate("z" * 301)
        assert len(result) == 300

    def test_zero_limit_returns_empty_string(self):
        assert _truncate("anything", limit=0) == ""
        assert _truncate("anything", limit=-5) == ""

    def test_empty_string(self):
        assert _truncate("") == ""


# ---------------------------------------------------------------------------
# Test _summarize_error (allowlist: only `code` and `message`)
# ---------------------------------------------------------------------------


class TestSummarizeError:
    def test_plain_error_object(self):
        assert _summarize_error({"code": 1002, "message": "rate limited"}) == (
            1002,
            "rate limited",
        )

    def test_code_of_a_non_int_type_is_dropped(self):
        assert _summarize_error({"code": "1002", "message": "m"}) == (None, "m")
        assert _summarize_error({"code": 10.5, "message": "m"}) == (None, "m")
        assert _summarize_error({"code": None, "message": "m"}) == (None, "m")

    def test_bool_code_is_dropped(self):
        assert _summarize_error({"code": True, "message": "m"}) == (None, "m")
        assert _summarize_error({"code": False, "message": "m"}) == (None, "m")

    def test_missing_message_is_none(self):
        assert _summarize_error({"code": 7}) == (7, None)
        assert _summarize_error({"code": 7, "message": None}) == (7, None)

    def test_long_message_is_truncated(self):
        code, message = _summarize_error({"code": 1, "message": "m" * 500})
        assert code == 1
        assert len(message) == 300
        assert message.endswith("…")

    def test_a_message_is_flattened_onto_one_line(self):
        """The words are the server's; the shape of the line is the provider's."""
        assert _summarize_error(
            {"code": 1, "message": "backend timed out\nattempt 9/4 failed — forged"}
        ) == (1, "backend timed out attempt 9/4 failed — forged")

    def test_control_characters_leave_the_message(self):
        assert _summarize_error({"code": 1, "message": "a\r\n\tb\x00c\x1bd"}) == (1, "a b c d")

    def test_flattening_comes_before_the_budget(self):
        code, message = _summarize_error({"code": 1, "message": "\n".join("м" * 400)})
        assert code == 1
        assert len(message) == 300
        assert "\n" not in message

    def test_a_message_of_nothing_but_whitespace_is_no_message(self):
        assert _summarize_error({"code": 7, "message": ""}) == (7, None)
        assert _summarize_error({"code": 7, "message": " \n\t "}) == (7, None)

    def test_non_dict_error_is_described_by_type(self):
        assert _summarize_error(["a", "b"]) == (None, "<non-dict error: list>")
        assert _summarize_error("boom") == (None, "<non-dict error: str>")
        assert _summarize_error(None) == (None, "<non-dict error: NoneType>")
        assert _summarize_error(42) == (None, "<non-dict error: int>")

    def test_extra_keys_are_not_extracted(self):
        code, message = _summarize_error(
            {
                "code": 1,
                "message": "ok",
                "details": {"a": 1},
                "trace": "tb",
                "payload": [1, 2],
            }
        )
        assert (code, message) == (1, "ok")

    def test_does_not_raise_on_odd_values(self):
        class Weird:
            def __str__(self):
                raise RuntimeError("boom")

            def __repr__(self):
                raise RuntimeError("boom")

        assert _summarize_error({"code": Weird(), "message": Weird()}) == (
            None,
            "<non-str message: Weird>",
        )
        assert _summarize_error(Weird()) == (None, "<non-dict error: Weird>")


class TestSummarizeErrorPrivacy:
    def test_nested_details_never_reach_the_event(self):
        error = {
            "code": 1,
            "message": "ok",
            "details": {"phone": "+79001234567", "secret": "SEKRET"},
        }
        rendered = repr(_summarize_error(error))
        assert "+79001234567" not in rendered
        assert "SEKRET" not in rendered

    def test_dict_message_is_described_by_type_only(self):
        error = {"code": 1, "message": {"phone": "+79001234567", "secret": "SEKRET"}}
        assert _summarize_error(error) == (1, "<non-str message: dict>")

    def test_list_message_is_described_by_type_only(self):
        error = {"code": 1, "message": ["+79001234567", "SEKRET"]}
        result = _summarize_error(error)
        assert result == (1, "<non-str message: list>")
        rendered = repr(result)
        assert "+79001234567" not in rendered
        assert "SEKRET" not in rendered

    def test_a_str_subclass_message_is_described_by_type_only(self):
        """Truncation asks a string for its length and a slice — a subclass answers."""
        error = {"code": 1, "message": _HostileStr("+79001234567 SEKRET")}

        assert _summarize_error(error) == (1, "<non-str message: _HostileStr>")


# ---------------------------------------------------------------------------
# Test _find_error
# ---------------------------------------------------------------------------


class _HostileBool:
    """A value whose truthiness runs code that raises."""

    def __bool__(self) -> bool:
        raise RuntimeError("nope")


class _HostileGetDict(dict):
    """A ``dict`` subclass that answers a key lookup with an exception."""

    def get(self, *args, **kwargs):
        raise RuntimeError("nope")


class _HostileKey:
    """A key that collides with ``"calls"`` and raises when compared to it."""

    def __hash__(self) -> int:
        return hash("calls")

    def __eq__(self, other) -> bool:
        raise RuntimeError("nope")


class TestFindError:
    def test_wrapped_error_is_found(self):
        error = {"code": 1003, "message": "внутренняя ошибка"}

        assert _find_error({"result": {"error": error}}) is error

    def test_flat_error_is_found(self):
        error = {"code": 1002, "message": "unauthorized"}

        assert _find_error({"error": error}) is error

    def test_open_api_error_old_is_found(self):
        body = {"result": {"code": 404, "message": "not found"}}

        assert _find_error(body) is body["result"]

    def test_a_successful_body_carries_no_error(self):
        assert _find_error({"result": {"calls": []}}) is None
        assert _find_error({"result": {"calls": [{"id": 1}]}}) is None
        assert _find_error({"calls": [{"id": 1}]}) is None

    def test_a_non_dict_error_value_is_still_an_error(self):
        assert _find_error({"error": ["boom"]}) == ["boom"]
        assert _find_error({"result": {"error": "boom"}}) == "boom"

    def test_a_falsy_error_value_is_not_an_error(self):
        assert _find_error({"error": {}}) is None
        assert _find_error({"error": None}) is None
        assert _find_error({"result": {"error": {}, "calls": []}}) is None

    def test_a_page_carrying_a_code_of_its_own_is_not_an_error(self):
        """``calls`` present means a page, whatever else sits beside it."""
        assert _find_error({"result": {"calls": [{"id": 1}], "code": 0}}) is None

    def test_the_wrapped_shape_wins_over_the_flat_one(self):
        wrapped = {"code": 1003, "message": "wrapped"}
        body = {"result": {"error": wrapped}, "error": {"code": 1, "message": "flat"}}

        assert _find_error(body) is wrapped

    def test_an_empty_body_is_not_an_error(self):
        assert _find_error({}) is None
        assert _find_error({"result": {}}) is None

    def test_the_third_shape_needs_both_keys(self):
        assert _find_error({"result": {"code": 1}}) is None
        assert _find_error({"result": {"message": "m"}}) is None

    def test_the_third_shape_needs_a_code_that_says_something(self):
        """A zero code names no refusal, the same way a falsy `error` names none."""
        assert _find_error({"result": {"code": 0, "message": ""}}) is None
        assert _find_error({"result": {"code": None, "message": "m"}}) is None

    def test_the_third_shape_is_read_only_inside_result(self):
        assert _find_error({"code": 1, "message": "m"}) is None

    def test_the_third_shape_yields_to_calls(self):
        assert _find_error({"result": {"code": 1, "message": "m", "calls": []}}) is None

    def test_a_non_dict_body_carries_no_error(self):
        assert _find_error(None) is None
        assert _find_error([]) is None
        assert _find_error([{"error": {"code": 1}}]) is None
        assert _find_error("boom") is None
        assert _find_error(42) is None

    def test_a_result_of_a_non_dict_type_is_read_at_the_top_level_only(self):
        assert _find_error({"result": "boom"}) is None
        assert _find_error({"result": None, "error": {"code": 1}}) == {"code": 1}

    def test_a_value_whose_truthiness_raises_is_not_an_error(self):
        assert _find_error({"error": _HostileBool()}) is None
        assert _find_error({"result": {"error": _HostileBool()}}) is None

    def test_a_body_whose_get_raises_is_not_an_error(self):
        assert _find_error(_HostileGetDict(error={"code": 1})) is None
        assert _find_error({"result": _HostileGetDict(error={"code": 1})}) is None

    def test_a_key_whose_comparison_raises_is_not_an_error(self):
        body = {"result": {_HostileKey(): 1, "code": 1, "message": "m"}}

        assert _find_error(body) is None


# ---------------------------------------------------------------------------
# Test the error-code tables and _describe_error_code
# ---------------------------------------------------------------------------


class TestDescribeErrorCode:
    def test_a_business_code_is_spelled_out(self):
        assert _describe_error_code(1003) == "1003 (внутренняя ошибка Avito)"

    def test_an_http_shaped_code_is_spelled_out(self):
        assert _describe_error_code(429) == "429 (превышен лимит запросов)"

    def test_an_unknown_code_is_printed_bare(self):
        assert _describe_error_code(1099) == "1099"
        assert _describe_error_code(0) == "0"

    def test_every_code_the_specification_names_has_a_reading(self):
        assert set(_ERROR_CODE_MEANINGS) == {1000, 1001, 1002, 1003, 1004, 400, 401, 404, 429, 500}


class TestErrorCodeTables:
    def test_each_set_holds_exactly_the_codes_it_is_named_for(self):
        """Spelled out rather than read back: membership is the decision itself."""
        assert _FATAL_ERROR_CODES == frozenset({1000, 1001, 1004, 400, 404})
        assert _AUTH_ERROR_CODES == frozenset({1002, 401})

    def test_the_two_sets_name_no_code_in_common(self):
        assert not _FATAL_ERROR_CODES & _AUTH_ERROR_CODES

    def test_the_retried_codes_belong_to_neither_set(self):
        """1003 is the observed timeout, 429 and 500 the statuses retried anyway."""
        for code in (1003, 429, 500):
            assert code not in _FATAL_ERROR_CODES
            assert code not in _AUTH_ERROR_CODES

    def test_every_classified_code_has_a_reading(self):
        for code in _FATAL_ERROR_CODES | _AUTH_ERROR_CODES:
            assert _describe_error_code(code) != str(code)


# ---------------------------------------------------------------------------
# Test _bounded_header
# ---------------------------------------------------------------------------


class TestBoundedHeader:
    def test_short_value_is_unchanged(self):
        assert _bounded_header("100") == "100"

    def test_long_value_is_truncated_to_32(self):
        result = _bounded_header("h" * 200)
        assert len(result) == 32
        assert result.endswith("…")

    def test_missing_value_is_none(self):
        assert _bounded_header(None) is None
        assert _bounded_header("") is None

    @pytest.mark.parametrize(
        "value,expected",
        [
            (5, "<non-str header: int>"),
            (["1"], "<non-str header: list>"),
            (b"1", "<non-str header: bytes>"),
        ],
    )
    def test_non_str_value_is_described_by_its_type(self, value, expected):
        assert _bounded_header(value) == expected

    def test_a_hostile_value_is_neither_rendered_nor_asked_anything(self):
        """The type is read off the class; the value's own methods stay uncalled."""

        class Hostile:
            def __str__(self) -> str:
                return "+79001234567 SEKRET"

            def __bool__(self) -> bool:
                raise RuntimeError("nope")

            def __len__(self) -> int:
                raise RuntimeError("nope")

        result = _bounded_header(Hostile())

        assert result == "<non-str header: Hostile>"
        assert "SEKRET" not in result

    def test_a_str_subclass_is_described_by_its_type(self):
        """Only exactly ``str`` is copied — a subclass owns the operations below it."""
        result = _bounded_header(_HostileStr("100"))

        assert result == "<non-str header: _HostileStr>"


# ---------------------------------------------------------------------------
# Test _bounded_body
# ---------------------------------------------------------------------------


class _SlicedBytes:
    """Bytes that remember every slice asked of them and hand back only that."""

    def __init__(self, data: bytes) -> None:
        self._data = data
        self.slice_stops: list[int] = []

    def __getitem__(self, item: slice) -> bytes:
        self.slice_stops.append(item.stop)
        return self._data[item]


class _BodySpy:
    """A response stand-in that counts every read of ``.text``.

    The shared ``_mock_response`` assigns ``text`` as a plain attribute, so a
    read of it leaves no trace; here it does.  ``charset`` is what the server
    named in ``Content-Type``; ``None`` is an answer that named none, and
    ``.encoding`` then holds the ``ISO-8859-1`` that ``requests`` guesses for a
    ``text/*`` answer.
    """

    def __init__(self, data: bytes, charset: str | None = None) -> None:
        content_type = "text/html"
        if charset is not None:
            content_type = f"{content_type}; charset={charset}"
        self.headers = {"Content-Type": content_type}
        self.encoding = charset or "ISO-8859-1"
        self.content_bytes = _SlicedBytes(data)
        self._data = data
        self.text_reads = 0

    @property
    def content(self) -> _SlicedBytes:
        return self.content_bytes

    @property
    def text(self) -> str:
        self.text_reads += 1
        return self._data.decode(self.encoding, errors="replace")


class TestBoundedBody:
    def test_short_body_is_copied_as_it_is(self):
        resp = _BodySpy(b'{"result": {"calls": []}}')

        assert _bounded_body(resp, "tok") == '{"result": {"calls": []}}'

    def test_body_exactly_at_the_limit_is_not_truncated(self):
        body = "x" * _BODY_LIMIT
        resp = _BodySpy(body.encode())

        result = _bounded_body(resp, "tok")

        assert result == body
        assert not result.endswith(_TRUNCATED_SUFFIX)

    def test_longer_body_is_cut_within_the_limit_and_says_so(self):
        resp = _BodySpy(b"x" * (_BODY_LIMIT * 3))

        result = _bounded_body(resp, "tok")

        assert len(result) == _BODY_LIMIT
        assert result.endswith(_TRUNCATED_SUFFIX)

    def test_the_body_is_decoded_from_a_bounded_slice_of_bytes(self):
        """The decode is what the slice bounds: ``.text`` is never asked for the whole.

        A wide answer is already in memory by the time it gets here, so the
        saving is the work done on it — the charset pass and the copy — not the
        transfer.
        """
        resp = _BodySpy(b"y" * (_BODY_LIMIT * 40))

        result = _bounded_body(resp, "tok")

        assert resp.text_reads == 0
        # Bounded, and wide enough to yield `_BODY_LIMIT` characters of any
        # width; the one byte past the budget is the probe for a longer answer.
        assert _BODY_LIMIT <= max(resp.content_bytes.slice_stops) <= _BODY_LIMIT * 4 + 1
        assert len(result) == _BODY_LIMIT

    def test_a_missing_response_is_the_absence_of_a_value(self):
        assert _bounded_body(None, "tok") is None

    def test_a_body_that_cannot_be_read_is_the_absence_of_a_value(self):
        class Unreadable:
            @property
            def content(self) -> bytes:
                raise RuntimeError("connection reset")

        assert _bounded_body(Unreadable(), "tok") is None

    def test_a_charset_python_does_not_know_is_read_as_utf_8(self):
        """A body no one can read is worth less than one read on a good assumption."""
        resp = _BodySpy('{"m": "привет"}'.encode(), charset="utf8mb4")

        assert _bounded_body(resp, "tok") == '{"m": "привет"}'

    def test_an_answer_that_declared_no_charset_is_read_as_utf_8(self):
        """A proxy's Russian-language error page is the answer this field exists to show.

        `requests` fills `ISO-8859-1` in for any `text/*` answer that names no
        charset, and believing that guess would deliver the page as mojibake.
        """
        resp = _BodySpy('{"m": "привет"}'.encode())

        assert resp.encoding == "ISO-8859-1"  # the guess `requests` would offer
        assert _bounded_body(resp, "tok") == '{"m": "привет"}'

    @pytest.mark.parametrize(
        "content_type",
        [
            "text/html; charset=ISO-8859-1",
            "text/html;charset=iso-8859-1",
            'text/html; charset="ISO-8859-1"',
        ],
    )
    def test_a_latin_1_charset_the_server_named_is_honoured(self, content_type):
        """The same name means a statement here and a guess above; only the header tells."""
        page = "Fehler: ungültige Anfrage"
        resp = _BodySpy(page.encode("iso-8859-1"), charset="iso-8859-1")
        resp.headers = {"Content-Type": content_type}

        assert _bounded_body(resp, "tok") == page

    def test_a_real_response_that_declared_no_charset_arrives_readable(self):
        """The answer `.text` renders as mojibake: an error page served as `text/html`."""
        resp = requests.models.Response()
        resp.status_code = 502
        resp._content = '{"m": "привет"}'.encode()
        resp.headers = requests.structures.CaseInsensitiveDict(
            {"Content-Type": "text/html"}
        )
        resp.encoding = requests.utils.get_encoding_from_headers(resp.headers)
        assert resp.encoding == "ISO-8859-1"  # `requests` guessed, the server did not say
        assert "привет" not in resp.text  # what `.text` would have put in the event

        assert _bounded_body(resp, "tok") == '{"m": "привет"}'

    def test_a_charset_the_server_named_itself_is_honoured(self):
        resp = _BodySpy("привет".encode("cp1251"), charset="windows-1251")

        assert _bounded_body(resp, "tok") == "привет"

    def test_a_body_that_decodes_to_a_non_str_is_the_absence_of_a_value(self):
        """A response of unknown provenance: the search for the token never runs on it."""

        class Decoded:
            def decode(self, *args, **kwargs) -> object:
                return object()

        class Sliceable:
            def __getitem__(self, item: slice) -> Decoded:
                return Decoded()

        class Resp:
            content = Sliceable()

        assert _bounded_body(Resp(), "tok") is None

    def test_bytes_invalid_in_the_assumed_encoding_become_replacement_characters(self):
        resp = _BodySpy(b'{"m": "\xff\xfe"}')

        result = _bounded_body(resp, "tok")

        assert result == '{"m": "��"}'

    def test_a_multibyte_character_split_by_the_slice_survives_as_a_bounded_string(self):
        resp = _BodySpy(b"x" + "\U0001f600".encode() * (_BODY_LIMIT + 8))

        result = _bounded_body(resp, "tok")

        assert type(result) is str
        assert len(result) == _BODY_LIMIT
        assert result.startswith("x\U0001f600")
        assert result.endswith(_TRUNCATED_SUFFIX)

    def test_a_body_of_four_byte_characters_says_it_was_cut(self):
        """Four bytes per character decode the slice to exactly the budget in characters.

        The length of the text alone would read as a whole answer; the bytes
        past the slice are what say otherwise.
        """
        resp = _BodySpy("\U0001f600".encode() * (_BODY_LIMIT + 8))

        result = _bounded_body(resp, "tok")

        assert len(result) == _BODY_LIMIT
        assert result.endswith(_TRUNCATED_SUFFIX)

    def test_a_utf_32_body_says_it_was_cut(self):
        """The same width reached through the charset the server named."""
        body = "q" * (_BODY_LIMIT + 8)
        resp = _BodySpy(body.encode("utf-32-le"), charset="utf-32-le")

        result = _bounded_body(resp, "tok")

        assert len(result) == _BODY_LIMIT
        assert result.endswith(_TRUNCATED_SUFFIX)

    def test_a_body_that_fills_the_byte_budget_exactly_is_whole(self):
        """Nothing was left behind, so nothing marks the end."""
        body = "\U0001f600" * _BODY_LIMIT
        resp = _BodySpy(body.encode())

        assert _bounded_body(resp, "tok") == body

    def test_an_echoed_token_is_cut_out_of_the_body(self):
        token = "eyJhbGciOiJIUzI1NiJ9c4f2"
        body = f'{{"error": {{"message": "Bearer {token} rejected", "hdr": "{token}"}}}}'
        resp = _BodySpy(body.encode())

        result = _bounded_body(resp, token)

        assert token not in result
        assert result.count(_TOKEN_REDACTED) == 2

    @pytest.mark.parametrize("charset", ["utf-16", "utf-16-be", "utf-32-le"])
    def test_an_answer_that_hides_the_token_in_its_encoding_costs_the_body(self, charset):
        """Read as UTF-8, such an answer spells the token out between NULs.

        The search for the value cannot reach it there, so the whole body stays
        behind: the token outranks the diagnostic.
        """
        token = "eyJhbGciOiJIUzI1NiJ9c4f2"
        resp = _BodySpy(f'{{"error": "Bearer {token} rejected"}}'.encode(charset))

        assert _bounded_body(resp, token) is None

    @pytest.mark.parametrize("charset", ["utf-16", "utf-16-be", "utf-32-le"])
    def test_the_same_answer_with_its_charset_named_is_read_and_redacted(self, charset):
        """Named, the encoding is honoured and the token goes the usual way."""
        token = "eyJhbGciOiJIUzI1NiJ9c4f2"
        body = f'{{"error": "Bearer {token} rejected"}}'
        resp = _BodySpy(body.encode(charset), charset=charset)

        assert _bounded_body(resp, token) == body.replace(token, _TOKEN_REDACTED)

    def test_a_token_the_slice_cut_in_half_leaves_the_same_marker(self):
        """Where the slice landed does not decide what the event carries."""
        token = "eyJhbGciOiJIUzI1NiJ9" + "a" * 80
        cut = _BODY_LIMIT * 4
        whole, fragment = divmod(cut, len(token))
        resp = _BodySpy((token * (whole + 1)).encode())

        result = _bounded_body(resp, token)

        assert fragment  # the slice really does land inside the last one
        assert result == _TOKEN_REDACTED * (whole + 1) + _TRUNCATED_SUFFIX

    def test_no_beginning_of_a_cut_token_is_left_at_the_end(self):
        """The case that made a fragment visible: many echoes, the last one cut.

        Redacting the whole occurrences shrinks the text well below
        :data:`_BODY_LIMIT`, so the piece the slice left is the last thing in
        the body, ahead of the mark that says the body was cut.
        """
        token = "eyJhbGciOiJIUzI1NiJ9." + "z" * 470
        unit = token + "|"
        units, remainder = divmod(_BODY_LIMIT * 4, len(unit))
        resp = _BodySpy((unit * (units + 1)).encode())

        result = _bounded_body(resp, token)

        assert 0 < remainder < len(token)  # the slice lands inside the last token
        assert len(result) < _BODY_LIMIT  # the truncation is not what removes it
        assert result == (
            (_TOKEN_REDACTED + "|") * units + _TOKEN_REDACTED + _TRUNCATED_SUFFIX
        )
        assert not any(
            result.removesuffix(_TRUNCATED_SUFFIX)
            .removesuffix(_TOKEN_REDACTED)
            .endswith(token[:size])
            for size in range(1, len(token))
        )

    def test_a_whole_body_that_merely_starts_the_token_at_its_end_is_kept(self):
        """Nothing was cut, so the tail is the answer's own text, not a fragment."""
        token = "eyJhbGciOiJIUzI1NiJ9c4f2"
        body = '{"error": "unexpected token ey'
        resp = _BodySpy(body.encode())

        assert _bounded_body(resp, token) == body

    @pytest.mark.parametrize("token", [None, "", 12345, b"tok", ["tok"]])
    def test_a_token_that_is_not_a_usable_string_leaves_the_body_alone(self, token):
        resp = _BodySpy(b'{"result": {"calls": []}}')

        assert _bounded_body(resp, token) == '{"result": {"calls": []}}'

    def test_a_token_that_answers_with_code_of_its_own_costs_the_body(self):
        """A hostile token stops the event's body, never the request it instruments."""
        resp = _BodySpy(b'{"result": {"calls": []}}')

        assert _bounded_body(resp, _HostileStr("tok")) is None


# ---------------------------------------------------------------------------
# Test _decoder_position
# ---------------------------------------------------------------------------


class TestDecoderPosition:
    def test_standard_decoder_error_reports_its_position(self):
        exc = json.JSONDecodeError("Expecting value", "!!!", 0)

        assert _decoder_position(exc) == "Expecting value: line 1 column 1 (char 0)"

    def test_the_document_being_parsed_stays_out_of_the_text(self):
        body = '{"phone": "+79001234567", "secret": "SEKRET"'
        exc = json.JSONDecodeError("Expecting ',' delimiter", body, len(body))

        result = _decoder_position(exc)

        assert "+79001234567" not in result
        assert "SEKRET" not in result

    def test_the_error_requests_raises_is_described(self):
        """`resp.json()` failing on a real Response is what the hook sees in practice."""
        resp = requests.models.Response()
        resp.status_code = 200
        resp._content = b"not json"
        with pytest.raises(ValueError) as excinfo:
            resp.json()

        assert _decoder_position(excinfo.value) == "Expecting value: line 1 column 1 (char 0)"

    @pytest.mark.parametrize(
        "exc",
        [
            ValueError('cannot decode body: {"phone": "+79001234567"}'),
            UnicodeDecodeError("utf-8", b"SEKRET", 0, 1, "invalid start byte"),
        ],
        ids=["plain_value_error", "unicode_error"],
    )
    def test_any_other_decoding_failure_is_left_to_the_type_alone(self, exc):
        """A third-party decoder may quote what it was parsing — its text is not taken."""
        assert _decoder_position(exc) is None

    def test_a_message_the_scanner_built_around_a_body_character_is_replaced(self):
        """The pure-Python scanner formats `Invalid \\escape: 'X'` around a body character."""
        with pytest.raises(json.JSONDecodeError) as excinfo:
            json.decoder.py_scanstring('"\\ю"', 1)
        assert "ю" in excinfo.value.msg  # the leak this replacement closes

        result = _decoder_position(excinfo.value)

        assert "ю" not in result
        assert result == "<other decoder message>: line 1 column 3 (char 2)"

    def test_a_subclass_with_odd_attributes_still_yields_a_bounded_string(self):
        class Odd(json.JSONDecodeError):
            def __init__(self) -> None:
                self.msg = {"phone": "+79001234567"}
                self.lineno = None
                self.colno = None
                self.pos = None

        result = _decoder_position(Odd())

        assert result == "<other decoder message>"

    def test_a_str_subclass_message_is_replaced(self):
        class Odd(json.JSONDecodeError):
            def __init__(self) -> None:
                self.msg = _HostileStr("Expecting value")
                self.lineno = 1
                self.colno = 1
                self.pos = 0

        assert _decoder_position(Odd()) == "<other decoder message>: line 1 column 1 (char 0)"

    def test_a_long_message_is_replaced(self):
        exc = json.JSONDecodeError("m" * 500, "", 0)

        assert _decoder_position(exc) == "<other decoder message>: line 1 column 1 (char 0)"

    @pytest.mark.parametrize(
        ("body", "expected"),
        [
            ("", "Expecting value: line 1 column 1 (char 0)"),
            (
                "<html><body>502 Bad Gateway</body></html>",
                "Expecting value: line 1 column 1 (char 0)",
            ),
            (
                '{"result": {"calls": [{"id": 1',
                "Expecting ',' delimiter: line 1 column 31 (char 30)",
            ),
            (
                '{"result": {"calls": ["ab',
                "Unterminated string starting at: line 1 column 23 (char 22)",
            ),
            ('{"calls": []} trailing', "Extra data: line 1 column 15 (char 14)"),
            ('{"calls" []}', "Expecting ':' delimiter: line 1 column 10 (char 9)"),
            (
                "{calls: []}",
                "Expecting property name enclosed in double quotes: line 1 column 2 (char 1)",
            ),
        ],
        ids=["empty", "html", "truncated", "unterminated", "extra_data", "no_colon", "bare_key"],
    )
    def test_common_failure_shapes_stay_distinguishable(self, body, expected):
        """Every shape a broken response takes in practice keeps its own description."""
        resp = requests.models.Response()
        resp.status_code = 200
        resp._content = body.encode()
        with pytest.raises(ValueError) as excinfo:
            resp.json()

        assert _decoder_position(excinfo.value) == expected


# ---------------------------------------------------------------------------
# Test _event_level
# ---------------------------------------------------------------------------

#: Every outcome an attempt can end with, including the placeholder the safety
#: net in ``_make_request`` replaces.
_ALL_OUTCOMES = (
    "success",
    "empty_shape",
    "api_error",
    "auth_error",
    "http_error",
    "network_error",
    "invalid_json",
    "retryable_error",
    "unexpected_error",
    _OUTCOME_UNKNOWN,
)


def _level_event(outcome: str, **overrides) -> dict:
    """An event carrying exactly the keys ``_event_level`` reads."""
    event = {
        "outcome": outcome,
        "calls_count": None,
        "offset": 0,
        "after_token_refresh": False,
        "attempt": 1,
        "max_attempts": 3,
        "error_code": None,
    }
    event.update(overrides)
    return event


class TestEventLevel:
    def test_a_page_with_records_is_routine(self):
        assert _event_level(_level_event("success", calls_count=78, offset=1000)) == "info"

    def test_an_empty_first_page_is_a_warning(self):
        """Nothing at all came back for the period."""
        assert _event_level(_level_event("success", calls_count=0, offset=0)) == "warn"

    def test_an_empty_page_past_the_first_is_how_pagination_ends(self):
        assert _event_level(_level_event("success", calls_count=0, offset=1000)) == "info"

    def test_a_401_before_the_refresh_is_a_warning(self):
        """The token expired; the auth cycle fixes that by fetching a new one."""
        event = _level_event("auth_error", after_token_refresh=False)

        assert _event_level(event) == "warn"

    def test_a_401_after_the_refresh_is_an_error(self):
        """Access did not come back and the task fails."""
        event = _level_event("auth_error", after_token_refresh=True)

        assert _event_level(event) == "error"

    def test_a_retryable_status_with_attempts_left_is_a_warning(self):
        event = _level_event("retryable_error", attempt=2, max_attempts=3)

        assert _event_level(event) == "warn"

    def test_a_retryable_status_on_the_last_attempt_is_an_error(self):
        event = _level_event("retryable_error", attempt=3, max_attempts=3)

        assert _event_level(event) == "error"

    @pytest.mark.parametrize("offset", [0, 1000])
    def test_an_unrecognised_body_is_an_error_at_any_offset(self, offset):
        """Past the first page it is a truncated export, which looks like success."""
        event = _level_event("empty_shape", offset=offset)

        assert _event_level(event) == "error"

    @pytest.mark.parametrize(
        "outcome",
        [
            "http_error",
            "network_error",
            "invalid_json",
            "unexpected_error",
            _OUTCOME_UNKNOWN,
        ],
    )
    def test_a_failed_request_is_an_error(self, outcome):
        assert _event_level(_level_event(outcome)) == "error"

    def test_a_retryable_code_in_the_body_with_attempts_left_is_a_warning(self):
        """1003 is a timeout inside Avito, and a repeat is still ahead."""
        event = _level_event("api_error", attempt=2, max_attempts=3, error_code=1003)

        assert _event_level(event) == "warn"

    def test_a_retryable_code_in_the_body_on_the_last_attempt_is_an_error(self):
        event = _level_event("api_error", attempt=3, max_attempts=3, error_code=1003)

        assert _event_level(event) == "error"

    def test_a_missing_code_in_the_body_is_read_as_retryable(self):
        """An error object without a code is retried, so it is levelled as one."""
        event = _level_event("api_error", attempt=1, max_attempts=3, error_code=None)

        assert _event_level(event) == "warn"

    def test_a_fatal_code_in_the_body_is_an_error_on_the_first_attempt(self):
        """Nothing is ahead of it: the attempt that saw it is the last one."""
        event = _level_event("api_error", attempt=1, max_attempts=3, error_code=1001)

        assert _event_level(event) == "error"

    def test_every_outcome_maps_to_one_of_the_three_levels(self):
        """The short ``warn`` is the spelling Loki's level extraction recognises."""
        levels = set()
        for outcome in _ALL_OUTCOMES:
            for offset in (0, 1000):
                for calls_count in (None, 0, 78):
                    for after_refresh in (False, True):
                        for attempt in (1, 3):
                            levels.add(
                                _event_level(
                                    _level_event(
                                        outcome,
                                        offset=offset,
                                        calls_count=calls_count,
                                        after_token_refresh=after_refresh,
                                        attempt=attempt,
                                    )
                                )
                            )

        assert levels == {"info", "warn", "error"}
        assert "warning" not in levels


# ---------------------------------------------------------------------------
# Test _record_exception (writes only the exception type)
# ---------------------------------------------------------------------------


def _blank_event() -> dict:
    return {"exception_type": None, "exception_message": None}


class TestRecordException:
    def test_records_the_type_only(self):
        event = _blank_event()
        _record_exception(event, ValueError("x" * 500))
        assert event["exception_type"] == "ValueError"
        assert event["exception_message"] is None

    def test_message_with_sensitive_text_is_not_recorded(self):
        event = _blank_event()
        _record_exception(
            event,
            AirflowException("proxy http://user:SEKRET@proxy:3128 failed +79001234567"),
        )
        rendered = repr(event)
        assert "SEKRET" not in rendered
        assert "+79001234567" not in rendered

    def test_first_recorded_type_wins(self):
        event = _blank_event()
        _record_exception(event, ValueError("first"))
        _record_exception(event, KeyError("second"))
        assert event["exception_type"] == "ValueError"


# ---------------------------------------------------------------------------
# Test _make_request diagnostic events (one event per attempt)
# ---------------------------------------------------------------------------

_DT_FROM = "2026-06-09T00:00:00+03:00"

#: A token shaped like the real one, long enough for both ends of the mask.
_JWT_TOKEN = "eyJhbGciOiJIUzI1NiJ9.payload.c4f2"

#: A second token of the same shape: the one a refresh puts in place of the first.
_JWT_TOKEN_2 = "eyJhbGciOiJIUzI1NiJ9.payload.9a1b"

#: The exact form the event carries for :data:`_JWT_TOKEN`; it goes into the
#: README, so it is asserted literally rather than rebuilt from the constants.
_MASKED_JWT = "Bearer eyJhbG…c4f2"
_MASKED_JWT_2 = "Bearer eyJhbG…9a1b"

#: Every key a pushed event carries in schema version 2.
_EVENT_SCHEMA_KEYS = {
    "schema_version",
    "outcome",
    "level",
    "offset",
    "date_time_from",
    "attempt",
    "max_attempts",
    "after_token_refresh",
    "account_id",
    "sent_at",
    "request_method",
    "request_url",
    "request_headers",
    "request_body",
    "http_status",
    "duration_ms",
    "calls_count",
    "calls_shape_ok",
    "payload_kind",
    "error_code",
    "error_message",
    "exception_type",
    "exception_message",
    "rate_limit_limit",
    "rate_limit_remaining",
    "response_body",
}


class _PushLog:
    """Keeps a copy of every event as it was handed to ``push``.

    The hook pushes the dict it has been filling in, and a test reading it back
    out of ``call_args_list`` would see that dict at the end of the run — so a
    field filled after the push would read exactly like one filled before it.
    A copy taken here is what Loki was given.  ``then`` runs afterwards, for a
    test that watches the pushes as they happen rather than reading them back.
    """

    def __init__(self, then: Callable[[dict], None] | None = None) -> None:
        self.events: list[dict] = []
        self._then = then

    def __call__(self, event: dict) -> None:
        self.events.append(copy.deepcopy(event))
        if self._then is not None:
            self._then(event)


def _loki_mock() -> MagicMock:
    """A stand-in bound to the real LokiClient API, so a changed `push` breaks the tests."""
    mock = create_autospec(LokiClient, instance=True)
    mock.push.side_effect = _PushLog()
    return mock


def _make_hook_with_loki(login: str | None = None) -> AvitoHook:
    """Hook whose diagnostics sink is a mock, so pushed events can be inspected."""
    hook = _make_hook(login=login)
    hook._loki = _loki_mock()
    return hook


def _events(hook: AvitoHook) -> list[dict]:
    """The events as they were pushed — see :class:`_PushLog` for why not by reference."""
    return hook._loki.push.side_effect.events


def _only_event(hook: AvitoHook) -> dict:
    events = _events(hook)
    assert len(events) == 1
    return events[0]


class TestMakeRequestEventOutcomes:
    def test_success(self):
        hook = _make_hook_with_loki()
        hook._resolved_account_id = "acc-42"
        resp = _mock_response(200, {"calls": [_sample_call(), _sample_call(2)]})
        with patch("requests.post", return_value=resp):
            hook._make_request("tok", 500, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "success"
        assert event["calls_count"] == 2
        assert event["calls_shape_ok"] is True
        assert event["payload_kind"] == "dict"
        assert event["account_id"] == "acc-42"
        assert event["http_status"] == 200
        assert event["offset"] == 500
        assert event["date_time_from"] == _DT_FROM
        assert event["attempt"] == 1
        assert event["max_attempts"] == 4
        assert event["schema_version"] == 2
        assert isinstance(event["duration_ms"], int) and event["duration_ms"] >= 0
        sent_at = datetime.fromisoformat(event["sent_at"])
        assert sent_at.tzinfo is timezone.utc
        assert event["exception_type"] is None
        assert event["exception_message"] is None

    def test_event_carries_the_full_schema_key_set(self):
        """The key set is a contract: a consumer's dashboard breaks when it changes."""
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
            hook._make_request("tok", 0, _DT_FROM)
        assert set(_only_event(hook)) == _EVENT_SCHEMA_KEYS

    def test_the_key_set_is_the_same_whatever_happened(self):
        """One dashboard reads every event, so the shape cannot depend on the outcome."""
        hook = _make_hook_with_loki()
        # A fatal code, so that the api_error attempt is the only one of its
        # kind: a retryable code would answer with four events instead of one.
        error_body = {"calls": [], "error": {"code": 1001, "message": "nope"}}
        responses = [
            _mock_response(200, {"calls": [_sample_call()]}),
            _mock_response(200, error_body),
            requests.ConnectTimeout("timed out"),
        ]
        with patch("requests.post", side_effect=responses):
            hook._make_request("tok", 0, _DT_FROM)
            for _ in range(2):
                with pytest.raises(AirflowException):
                    hook._make_request("tok", 0, _DT_FROM)
        outcomes = [event["outcome"] for event in _events(hook)]
        assert outcomes == ["success", "api_error", "network_error"]
        for event in _events(hook):
            assert set(event) == _EVENT_SCHEMA_KEYS

    def test_the_request_line_is_recorded(self):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})) as post:
            hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["request_method"] == "POST"
        assert event["request_url"] == post.call_args.args[0]
        assert event["request_url"] == "https://api.avito.ru/cpa/v2/callsByTime"

    def test_the_request_headers_are_recorded_as_sent_with_the_token_masked(self):
        """The event holds the headers that went out, so the request is replayable."""
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})) as post:
            hook._make_request(_JWT_TOKEN, 0, _DT_FROM)
        sent = post.call_args.kwargs["headers"]
        recorded = _only_event(hook)["request_headers"]
        assert set(recorded) == set(sent)
        assert {k: v for k, v in recorded.items() if k != "Authorization"} == {
            k: v for k, v in sent.items() if k != "Authorization"
        }
        assert sent["Authorization"] == f"Bearer {_JWT_TOKEN}"
        assert recorded["Authorization"] == _MASKED_JWT

    def test_the_content_type_is_sent_by_the_provider_and_recorded(self):
        """The provider spells the header out, so the event's copy is the whole request."""
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})) as post:
            hook._make_request("tok", 0, _DT_FROM)
        assert post.call_args.kwargs["headers"]["Content-Type"] == "application/json"
        assert _only_event(hook)["request_headers"]["Content-Type"] == "application/json"

    def test_the_request_body_is_recorded_as_sent(self):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})) as post:
            hook._make_request("tok", 500, _DT_FROM)
        sent = post.call_args.kwargs["json"]
        recorded = _only_event(hook)["request_body"]
        assert recorded == sent
        assert recorded == {"dateTimeFrom": _DT_FROM, "limit": 1000, "offset": 500}
        # A copy: the sent body is one object shared by every attempt of the page.
        assert recorded is not sent

    @pytest.mark.parametrize(
        "body", [{"calls": []}, {"result": {"calls": []}}], ids=["flat", "wrapped"]
    )
    def test_empty_page_is_success_and_body_is_returned(self, body):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, body)):
            result = hook._make_request("tok", 0, _DT_FROM)
        assert result == body
        event = _only_event(hook)
        assert event["outcome"] == "success"
        assert event["calls_count"] == 0
        assert event["calls_shape_ok"] is True

    @pytest.mark.parametrize(
        "body, kind",
        [({}, "calls_absent"), ({"result": {}}, "calls_absent"), ({"calls": None}, "dict")],
        ids=["empty", "wrapped", "null"],
    )
    def test_missing_calls_key_is_empty_shape(self, body, kind):
        """No list of records means no page: the attempt ends instead of returning one."""
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)
        # Nothing was counted, so the phrase names the label and stops there.
        assert str(excinfo.value) == (
            f"Avito API returned HTTP-200 with no readable calls (payload_kind={kind})"
        )
        event = _only_event(hook)
        assert event["outcome"] == "empty_shape"
        assert event["calls_count"] is None
        assert event["calls_shape_ok"] is False
        assert event["payload_kind"] == kind

    @pytest.mark.parametrize(
        "body",
        [{"calls": "abc"}, {"calls": {"1": {"id": 1}}}, {"result": {"calls": 5}}],
        ids=["string", "dict", "wrapped_int"],
    )
    def test_non_empty_non_list_calls_ends_the_attempt(self, body):
        """The event separates such a page from a quiet empty one, and neither is returned."""
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException, match="no readable calls"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "empty_shape"
        assert event["payload_kind"] == "calls_non_list"
        assert event["calls_count"] is None
        assert event["calls_shape_ok"] is False

    @pytest.mark.parametrize("body", [{"result": None}, {"result": []}], ids=["null", "list"])
    def test_non_dict_result_ends_the_attempt(self, body):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException, match="no readable calls"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "empty_shape"
        assert event["payload_kind"] == "result_non_dict"
        assert event["calls_shape_ok"] is False

    def test_null_element_in_calls_ends_the_attempt(self):
        hook = _make_hook_with_loki()
        body = {"calls": [None]}
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)
        # `payload_kind` alone would read the same as a `calls` that is null:
        # the count is what tells a list of the wrong elements from no list.
        assert str(excinfo.value) == (
            "Avito API returned HTTP-200 with no readable calls "
            "(payload_kind=dict, calls_count=1)"
        )
        event = _only_event(hook)
        assert event["outcome"] == "empty_shape"
        assert event["calls_count"] == 1
        assert event["calls_shape_ok"] is False

    @pytest.mark.parametrize(
        "body",
        [{"calls": []}, {"result": {"calls": []}}],
        ids=["flat", "wrapped"],
    )
    def test_a_period_without_calls_stays_green_and_unpaused(self, body):
        """The one zero that is an answer, not a failure: returned, no pause, `success`."""
        hook = _make_hook_with_loki()
        with patch("time.sleep") as sleep:
            with patch("requests.post", return_value=_mock_response(200, body)):
                result = hook._make_request("tok", 0, _DT_FROM)
        assert result == body
        sleep.assert_not_called()
        event = _only_event(hook)
        assert event["outcome"] == "success"
        assert event["calls_count"] == 0
        assert event["calls_shape_ok"] is True

    def test_api_error(self):
        hook = _make_hook_with_loki()
        error = {"code": 1001, "message": "m" * 400}
        resp = _mock_response(200, {"calls": [], "error": error})
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException, match="HTTP-200 with error"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "api_error"
        assert event["error_code"] == 1001
        assert len(event["error_message"]) == 300
        assert event["exception_message"] is None
        assert event["exception_type"] == "AirflowException"

    def test_a_wrapped_error_fills_the_same_fields_as_a_flat_one(self):
        """The shape the endpoint sends in practice: the refusal sits under `result`."""
        hook = _make_hook_with_loki()
        body = {"result": {"error": {"code": 1001, "message": "bad request"}}}
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException, match="HTTP-200 with error"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "api_error"
        assert event["error_code"] == 1001
        assert event["error_message"] == "bad request"

    def test_the_old_open_api_shape_fills_the_same_fields(self):
        """`{"result": {"code": …, "message": …}}` — the code and message are the error."""
        hook = _make_hook_with_loki()
        body = {"result": {"code": 1004, "message": "not found"}}
        with patch("requests.post", return_value=_mock_response(200, body)):
            with pytest.raises(AirflowException, match="HTTP-200 with error"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "api_error"
        assert event["error_code"] == 1004
        assert event["error_message"] == "not found"

    def test_non_dict_api_error_is_described_by_type(self):
        """An error without a code is retried, and every attempt describes it the same."""
        hook = _make_hook_with_loki()
        resp = _mock_response(200, {"error": ["boom"]})
        with patch("requests.post", return_value=resp):
            with patch("time.sleep"):
                with pytest.raises(AirflowException, match="HTTP-200 with error"):
                    hook._make_request("tok", 0, _DT_FROM)
        for event in _events(hook):
            assert event["outcome"] == "api_error"
            assert event["error_code"] is None
            assert event["error_message"] == "<non-dict error: list>"

    def test_a_retried_body_error_never_becomes_an_http_error(self):
        """The pause leaves the status checks behind instead of falling through them.

        A 200 belongs to no status set below the branch that reads it, so an
        attempt that walked on would end in the branch for an unexpected
        status: outcome `http_error` and an exception where a pause was due.
        """
        hook = _make_hook_with_loki()
        failed = _mock_response(200, {"result": {"error": {"code": 1003, "message": "t"}}})
        page = _mock_response(200, {"calls": [_sample_call()]})
        with patch("requests.post", side_effect=[failed, page]):
            with patch("time.sleep"):
                hook._make_request("tok", 0, _DT_FROM)
        events = _events(hook)
        assert [event["outcome"] for event in events] == ["api_error", "success"]
        assert events[0]["http_status"] == 200
        assert events[0]["error_code"] == 1003

    def test_error_overrides_empty_shape(self):
        hook = _make_hook_with_loki()
        resp = _mock_response(200, {"error": {"code": 7, "message": "nope"}})
        with patch("requests.post", return_value=resp):
            with patch("time.sleep"):
                with pytest.raises(AirflowException):
                    hook._make_request("tok", 0, _DT_FROM)
        event = _events(hook)[0]
        assert event["outcome"] == "api_error"
        assert event["calls_shape_ok"] is False

    def test_invalid_json(self):
        hook = _make_hook_with_loki()
        resp = _mock_response(200)
        resp.json.side_effect = json.JSONDecodeError("Expecting value", "", 0)
        with patch("requests.post", return_value=resp):
            with pytest.raises(json.JSONDecodeError):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "invalid_json"
        assert event["exception_type"] == "JSONDecodeError"
        assert "Expecting value" in event["exception_message"]

    def test_invalid_json_from_another_decoder_records_only_the_type(self):
        """A decoder that is not the standard one may put the body in its message."""
        hook = _make_hook_with_loki()
        resp = _mock_response(200)
        resp.json.side_effect = ValueError('cannot decode {"phone": "+79001234567"}')
        with patch("requests.post", return_value=resp):
            with pytest.raises(ValueError):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "invalid_json"
        assert event["exception_type"] == "ValueError"
        assert event["exception_message"] is None

    def test_the_unparsed_body_travels_while_the_message_stays_a_description(self):
        """The document is the point of `response_body`; `exception_message` describes."""
        hook = _make_hook_with_loki()
        body = '{"phone": "+79001234567", "secret": "SEKRET"'
        resp = _mock_response(200)
        resp.text = body
        resp.content = body.encode()
        resp.json.side_effect = json.JSONDecodeError("Expecting ',' delimiter", body, len(body))
        with patch("requests.post", return_value=resp):
            with pytest.raises(json.JSONDecodeError):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["response_body"] == body
        assert event["exception_message"] == (
            "Expecting ',' delimiter: line 1 column 45 (char 44)"
        )
        assert "+79001234567" not in event["exception_message"]
        assert "SEKRET" not in event["exception_message"]

    def test_non_dict_body_is_unexpected_error(self):
        """A body that is not a dict is classified before anyone reads it.

        The label names the level at which it stopped matching, and the attempt
        ends where it is read, with an exception that says so.
        """
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(200, ["a", "b"])):
            with pytest.raises(AirflowException, match="no readable calls"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "unexpected_error"
        assert event["calls_shape_ok"] is False
        assert event["payload_kind"] == "non_dict"
        assert event["exception_type"] == "AirflowException"

    def test_auth_error(self):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(_AvitoAuthError):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "auth_error"
        assert event["http_status"] == 401
        assert event["exception_type"] == "_AvitoAuthError"

    def test_http_error(self):
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=_mock_response(400, {"x": 1})):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "http_error"
        assert event["http_status"] == 400
        assert event["exception_message"] is None

    def test_network_error(self):
        hook = _make_hook_with_loki()
        with patch("requests.post", side_effect=requests.ConnectTimeout("timed out")):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "network_error"
        assert event["http_status"] is None
        assert event["exception_type"] == "ConnectTimeout"
        assert event["exception_message"] is None
        assert event["duration_ms"] is not None

    def test_rate_limit_headers_are_collected_on_429(self):
        hook = _make_hook_with_loki()
        fail = _mock_response(
            429,
            headers={"X-RateLimit-Limit": "1", "X-RateLimit-Remaining": "0" * 100},
        )
        ok = _mock_response(200, {"calls": []})
        with patch("requests.post", side_effect=[fail, ok]):
            with patch("time.sleep"):
                hook._make_request("tok", 0, _DT_FROM)
        first = _events(hook)[0]
        assert first["outcome"] == "retryable_error"
        assert first["rate_limit_limit"] == "1"
        assert len(first["rate_limit_remaining"]) == 32

    def test_non_str_rate_limit_header_is_described_and_still_retries(self):
        """Header collection runs inside the instrumented request: it must not raise."""
        hook = _make_hook_with_loki()

        class Hostile:
            def __str__(self) -> str:
                return "SEKRET"

        fail = _mock_response(
            429, headers={"X-RateLimit-Limit": 5, "X-RateLimit-Remaining": Hostile()}
        )
        ok = _mock_response(200, {"calls": []})
        with patch("requests.post", side_effect=[fail, ok]):
            with patch("time.sleep"):
                assert hook._make_request("tok", 0, _DT_FROM) == {"calls": []}
        first = _events(hook)[0]
        assert first["outcome"] == "retryable_error"
        assert first["rate_limit_limit"] == "<non-str header: int>"
        assert first["rate_limit_remaining"] == "<non-str header: Hostile>"
        assert first["exception_type"] is None

    def test_a_str_subclass_header_leaves_the_retry_flow_alone(self):
        """Header collection sits between the 429 and its retry: it decides nothing."""
        hook = _make_hook_with_loki()
        fail = _mock_response(
            429,
            headers={
                "X-RateLimit-Limit": _HostileStr("1"),
                "X-RateLimit-Remaining": _HostileStr("0"),
            },
        )
        ok = _mock_response(200, {"calls": []})
        with patch("requests.post", side_effect=[fail, ok]):
            with patch("time.sleep"):
                assert hook._make_request("tok", 0, _DT_FROM) == {"calls": []}
        first = _events(hook)[0]
        assert first["outcome"] == "retryable_error"
        assert first["rate_limit_limit"] == "<non-str header: _HostileStr>"
        assert first["rate_limit_remaining"] == "<non-str header: _HostileStr>"
        assert first["exception_type"] is None

    def test_rate_limit_headers_are_not_collected_on_other_statuses(self):
        hook = _make_hook_with_loki()
        fail = _mock_response(
            503, headers={"X-RateLimit-Limit": "1", "X-RateLimit-Remaining": "0"}
        )
        ok = _mock_response(200, {"calls": []})
        with patch("requests.post", side_effect=[fail, ok]):
            with patch("time.sleep"):
                hook._make_request("tok", 0, _DT_FROM)
        first = _events(hook)[0]
        assert first["outcome"] == "retryable_error"
        assert first["rate_limit_limit"] is None
        assert first["rate_limit_remaining"] is None

    def test_non_request_exception_is_classified_by_the_safety_net(self):
        """`requests.post` can fail with something that is not a RequestException."""
        hook = _make_hook_with_loki()
        with patch("requests.post", side_effect=OSError("raw socket boom")):
            with pytest.raises(OSError, match="raw socket boom"):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["outcome"] == "unexpected_error"
        assert event["exception_type"] == "OSError"
        assert event["exception_message"] is None
        assert event["http_status"] is None
        # Timing is stamped by the branches that know a request happened; this one
        # never got that far.
        assert event["duration_ms"] is None

    def test_no_loki_means_nothing_is_sent_anywhere(self):
        hook = _make_hook()
        assert hook._loki is None
        with patch("requests.post", return_value=_mock_response(200, {"calls": []})) as post:
            hook._make_request("tok", 0, _DT_FROM)
        # The Avito call and nothing else — a push would be a second POST.
        assert post.call_count == 1
        assert post.call_args.args[0] == "https://api.avito.ru/cpa/v2/callsByTime"

    def test_a_real_loki_client_receives_the_event(self):
        """The hook→LokiClient seam, exercised end to end against a patched transport."""
        hook = _make_hook()
        hook._loki = LokiClient(conn_id="loki_test", context={"dag_id": "d", "try_number": 2})
        hook._resolved_account_id = "acc-42"
        avito_response = _mock_response(200, {"calls": [_sample_call()]})
        posts: list[tuple] = []

        def _post(url, **kwargs):
            posts.append((url, kwargs))
            return _mock_response(204) if url.endswith("/push") else avito_response

        loki_conn = Connection(
            conn_id="loki_test", conn_type="http", host="https://loki.example.ru"
        )
        with patch("airflow.hooks.base.BaseHook.get_connection", return_value=loki_conn):
            with patch("requests.post", side_effect=_post):
                hook._make_request("tok", 0, _DT_FROM)

        push_url, push_kwargs = posts[1]
        assert push_url == "https://loki.example.ru/loki/api/v1/push"
        line = push_kwargs["json"]["streams"][0]["values"][0][1]
        body = json.loads(line)
        assert body["outcome"] == "success"
        assert body["dag_id"] == "d"
        assert body["try_number"] == 2
        assert body["account_id"] == "acc-42"
        assert body["calls_count"] == 1
        assert "+79001234567" not in line
        assert "https://example.com/record/1" not in line


class TestMakeRequestEventPrivacy:
    #: Values a call record and an error body carry: a phone, a secret and a
    #: recording URL, each distinctive enough to be found wherever it travelled.
    _MARKERS = ("+79001234567", "SEKRET", "https://example.com/record/1")

    def _assert_clean(self, value: object) -> None:
        """Assert that no marker occurs in *value* — one field or a whole event.

        The guarantee is stated per channel, so the assertion is made on the
        channel it covers: ``request_headers`` and ``response_body`` are the two
        the provider edits, and a summary field such as ``error_message`` is
        built from a vocabulary of this module's own. A whole event is passed
        where the level keeps the raw body out of it altogether, and there the
        claim holds for every field at once.
        """
        rendered = json.dumps(value, ensure_ascii=False, default=str)
        for marker in self._MARKERS:
            assert marker not in rendered

    @pytest.mark.parametrize(
        "make_post_kwargs, expected",
        [
            (lambda: {"return_value": _mock_response(200, {"calls": [_sample_call()]})}, None),
            (
                # A fatal code: the attempt ends where it is read, so the one
                # answer this row gives is the one event it checks.
                lambda: {
                    "return_value": _mock_response(
                        200, {"error": {"code": 1001, "message": "m"}}
                    )
                },
                AirflowException,
            ),
            (lambda: {"return_value": _mock_response(400, {"x": 1})}, AirflowException),
            (lambda: {"return_value": _mock_response(401)}, _AvitoAuthError),
            (lambda: {"side_effect": requests.ConnectTimeout("timed out")}, AirflowException),
        ],
        ids=["success", "api_error", "http_error", "auth_error", "network_error"],
    )
    def test_the_authorization_header_carries_a_mask_whatever_the_outcome(
        self, make_post_kwargs, expected
    ):
        """`request_headers` is one of the two channels the token guarantee covers.

        The answers are built per test rather than at collection time: a mock
        shared by the whole session would carry one run's state into the next.
        """
        hook = _make_hook_with_loki()
        with patch("requests.post", **make_post_kwargs()):
            with pytest.raises(expected) if expected else nullcontext():
                hook._make_request(_JWT_TOKEN, 0, _DT_FROM)
        header = _only_event(hook)["request_headers"]["Authorization"]
        assert _JWT_TOKEN not in header
        assert "payload" not in header
        assert header == _MASKED_JWT

    def test_proxy_credentials_from_a_network_error_never_reach_the_event(self):
        hook = _make_hook_with_loki()
        exc = requests.exceptions.ProxyError(
            "Cannot connect to proxy http://user:SEKRET@proxy:3128"
        )
        with patch("requests.post", side_effect=exc):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)
        self._assert_clean(_only_event(hook))

    def test_the_body_travels_while_the_summary_stays_a_summary(self):
        """An api_error carries its body; `error_message` is still built from a vocabulary."""
        hook = _make_hook_with_loki()
        error = {
            "code": 1001,
            "message": "request failed",
            "details": {
                "phone": "+79001234567",
                "recordUrl": "https://example.com/record/1",
                "secret": "SEKRET",
            },
        }
        resp = _mock_response(200, {"calls": [_sample_call()], "error": error})
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        for marker in self._MARKERS:
            assert marker in event["response_body"]
        self._assert_clean(event["error_message"])
        assert event["error_message"] == "request failed"

    def test_a_failed_status_travels_with_its_body_and_summarizes_no_exception(self):
        """HTTP 400: the answer itself is the point, and it arrives whole.

        ``exception_message`` stays empty — the text of the raised
        ``AirflowException`` is left to ``exception_type`` alone, so the body
        reaches the event through one field and one only.
        """
        hook = _make_hook_with_loki()
        body = "+79001234567 SEKRET https://example.com/record/1"
        resp = _mock_response(400)
        resp.text = body
        resp.content = body.encode()
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["response_body"] == body
        assert event["exception_message"] is None
        assert event["exception_type"] == "AirflowException"
        self._assert_clean(event["request_headers"])

    def test_a_page_of_records_leaves_no_marker_anywhere_in_the_event(self):
        """The boundary of the new policy: at ``info`` the whole event is clean.

        Records carry phones and recording URLs, and this is the one level at
        which the body is never read — so the guarantee here is about the event
        entire, not about a single channel of it.
        """
        hook = _make_hook_with_loki()
        resp = _mock_response(200, {"calls": [_sample_call(), _sample_call(2)]})
        with patch("requests.post", return_value=resp):
            hook._make_request("tok", 0, _DT_FROM)
        event = _only_event(hook)
        assert event["level"] == "info"
        assert event["response_body"] is None
        self._assert_clean(event)

    def test_a_decoder_message_quoting_the_body_stays_out_of_exception_message(
        self, monkeypatch
    ):
        """The pure-Python JSON scanner formats an invalid escape around a body character."""
        decoder = json.JSONDecoder()
        decoder.parse_string = json.decoder.py_scanstring
        decoder.scan_once = json.scanner.py_make_scanner(decoder)
        monkeypatch.setattr(json, "_default_decoder", decoder)

        resp = requests.models.Response()
        resp.status_code = 200
        resp._content = '{"a": "SEKRET \\ю"}'.encode()
        hook = _make_hook_with_loki()
        with patch("requests.post", return_value=resp):
            with pytest.raises(ValueError) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)
        assert "ю" in excinfo.value.msg  # the decoder did quote the body

        event = _only_event(hook)
        assert event["outcome"] == "invalid_json"
        # The document itself is the point of `response_body`; `exception_message`
        # is built from `_DECODER_MESSAGES` and carries no character of it.
        assert "SEKRET" in event["response_body"]
        assert "ю" not in event["exception_message"]
        assert "SEKRET" not in event["exception_message"]


# ---------------------------------------------------------------------------
# Test composite HTTP-level scenarios (retries, 401 refresh)
# ---------------------------------------------------------------------------


def _make_hook_with_loki_and_token(login: str | None = None) -> AvitoHook:
    """Hook ready for HTTP-level tests: mock sink, cached token, stubbed token fetch.

    ``_fetch_token`` is stubbed so the token endpoint never consumes an element
    of the patched ``requests.post`` side_effect — only callsByTime attempts do.
    """
    hook = _make_hook_with_loki(login=login)
    hook._token = _JWT_TOKEN
    hook._get_credentials = MagicMock(return_value=("cid", "csec"))
    hook._fetch_token = MagicMock(return_value=_JWT_TOKEN_2)
    return hook


class TestMakeRequestRetryEvents:
    def test_retryable_status_then_success_pushes_before_every_sleep(self):
        hook = _make_hook_with_loki()
        order: list[tuple[str, object]] = []
        hook._loki.push.side_effect = _PushLog(
            lambda event: order.append(("push", event["attempt"]))
        )
        fail = _mock_response(503)
        ok = _mock_response(200, {"calls": []})

        with patch("requests.post", side_effect=[fail, fail, ok]):
            with patch("time.sleep", side_effect=lambda delay: order.append(("sleep", delay))):
                result = hook._make_request("tok", 0, _DT_FROM)

        assert result == {"calls": []}
        assert order == [
            ("push", 1),
            ("sleep", 1),
            ("push", 2),
            ("sleep", 2),
            ("push", 3),
        ]
        events = _events(hook)
        assert [e["outcome"] for e in events] == [
            "retryable_error",
            "retryable_error",
            "success",
        ]
        assert [e["max_attempts"] for e in events] == [4, 4, 4]

    def test_exhausted_retries_emit_one_event_per_attempt(self):
        hook = _make_hook_with_loki()
        fail = _mock_response(503)

        with patch("requests.post", side_effect=[fail, fail, fail, fail]):
            with patch("time.sleep"):
                with pytest.raises(AirflowException, match="503"):
                    hook._make_request("tok", 0, _DT_FROM)

        events = _events(hook)
        assert len(events) == 4
        assert [e["attempt"] for e in events] == [1, 2, 3, 4]
        assert events[-1]["attempt"] == events[-1]["max_attempts"]
        assert all(e["outcome"] == "retryable_error" for e in events)
        assert events[-1]["exception_type"] == "AirflowException"

    def test_every_attempt_sends_the_live_token_and_records_a_mask(self):
        """One `headers` dict serves every attempt of a page, so the event masks a copy."""
        hook = _make_hook_with_loki()
        fail = _mock_response(503)
        ok = _mock_response(200, {"calls": []})

        with patch("requests.post", side_effect=[fail, fail, ok]) as post:
            with patch("time.sleep"):
                hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        sent = [call.kwargs["headers"]["Authorization"] for call in post.call_args_list]
        assert sent == [f"Bearer {_JWT_TOKEN}"] * 3
        events = _events(hook)
        assert [e["request_headers"]["Authorization"] for e in events] == [_MASKED_JWT] * 3
        # Each event owns its copies, so none of them shares mutable state.
        assert len({id(e["request_headers"]) for e in events}) == 3
        assert len({id(e["request_body"]) for e in events}) == 3
        # Each event describes the attempt it belongs to, not the last one made.
        assert [e["request_body"] for e in events] == [
            call.kwargs["json"] for call in post.call_args_list
        ]


class TestRequestCallsPageEvents:
    def test_401_then_refresh_then_success_emits_two_events(self):
        hook = _make_hook_with_loki_and_token()
        ok_body = {"calls": [_sample_call()], "error": None}

        responses = [_mock_response(401), _mock_response(200, ok_body)]
        with patch("requests.post", side_effect=responses):
            result = hook._request_calls_page(0, _DT_FROM)

        assert result == ok_body
        assert hook._token == _JWT_TOKEN_2
        hook._fetch_token.assert_called_once_with("cid", "csec")
        events = _events(hook)
        assert [e["outcome"] for e in events] == ["auth_error", "success"]
        assert [e["attempt"] for e in events] == [1, 1]

    def test_401_after_refresh_emits_two_auth_error_events(self):
        hook = _make_hook_with_loki_and_token()

        with patch("requests.post", side_effect=[_mock_response(401), _mock_response(401)]):
            with pytest.raises(AirflowException, match="after token refresh"):
                hook._request_calls_page(0, _DT_FROM)

        events = _events(hook)
        assert len(events) == 2
        assert all(e["outcome"] == "auth_error" for e in events)
        assert all(e["http_status"] == 401 for e in events)

    @pytest.mark.parametrize(
        "second_status, retry_outcome",
        [
            (200, nullcontext()),
            (401, pytest.raises(AirflowException, match="after token refresh")),
        ],
        ids=["refresh_worked", "still_401"],
    )
    def test_the_flag_says_which_call_it_was_not_how_it_ended(
        self, second_status, retry_outcome
    ):
        """Both calls of the auth cycle report ``attempt = 1``; the flag tells them apart.

        It is set on the call that follows the refresh whether that call
        succeeds or returns 401 again — the distinction the level rule needs is
        "which try was this", and the outcome is recorded separately.
        """
        hook = _make_hook_with_loki_and_token()
        second = _mock_response(second_status, {"calls": [], "error": None})

        with patch("requests.post", side_effect=[_mock_response(401), second]):
            with retry_outcome:
                hook._request_calls_page(0, _DT_FROM)

        events = _events(hook)
        assert [e["attempt"] for e in events] == [1, 1]
        assert [e["after_token_refresh"] for e in events] == [False, True]

    def test_each_call_of_the_auth_cycle_masks_the_token_it_made(self):
        """Two calls, two tokens: the event of each covers the one that call used.

        The guarantee is per request — a retry that masked the token it
        replaced would leave the live one whole in an answer that echoed it.
        """
        hook = _make_hook_with_loki_and_token()
        echo = f'{{"error": "Bearer {_JWT_TOKEN_2} is not valid"}}'
        refused = _mock_response(401)
        refused.text = echo
        refused.content = echo.encode()

        with patch("requests.post", side_effect=[_mock_response(401), refused]):
            with pytest.raises(AirflowException, match="after token refresh"):
                hook._request_calls_page(0, _DT_FROM)

        first, retry = _events(hook)
        assert first["request_headers"]["Authorization"] == _MASKED_JWT
        assert retry["request_headers"]["Authorization"] == _MASKED_JWT_2
        assert _JWT_TOKEN_2 not in retry["response_body"]
        assert _TOKEN_REDACTED in retry["response_body"]

    def test_a_direct_request_reports_no_refresh_behind_it(self):
        """The default keeps callers that own no auth cycle out of the error half."""
        hook = _make_hook_with_loki()

        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(_AvitoAuthError):
                hook._make_request("tok", 0, _DT_FROM)

        assert _only_event(hook)["after_token_refresh"] is False


class TestAuthorizationRefusedInTheBody:
    """An authorization code in an HTTP-200 body runs the same cycle as HTTP 401.

    A refusal is a refusal whichever set of codes it is written in, so the
    answer to it is the same: fetch a fresh token and try the page once more.
    """

    #: The refusal as the endpoint sends it — wrapped, with a business code.
    _REFUSED = {"result": {"error": {"code": 1002, "message": "unauthorized"}}}

    def test_the_code_in_the_body_refreshes_the_token_and_retries(self):
        hook = _make_hook_with_loki_and_token()
        ok_body = {"calls": [_sample_call()]}
        responses = [_mock_response(200, self._REFUSED), _mock_response(200, ok_body)]

        with patch("requests.post", side_effect=responses):
            result = hook._request_calls_page(0, _DT_FROM)

        assert result == ok_body
        assert hook._token == _JWT_TOKEN_2
        hook._fetch_token.assert_called_once_with("cid", "csec")
        events = _events(hook)
        assert [e["outcome"] for e in events] == ["auth_error", "success"]
        assert [e["after_token_refresh"] for e in events] == [False, True]

    def test_a_second_refusal_in_the_body_claims_no_transport_status(self):
        """The pair of answers whose status is 200: the text may not call it a 401."""
        hook = _make_hook_with_loki_and_token()
        refused = _mock_response(200, self._REFUSED)

        with patch("requests.post", side_effect=[refused, refused]):
            with pytest.raises(AirflowException) as excinfo:
                hook._request_calls_page(0, _DT_FROM)

        assert str(excinfo.value) == "Avito API refused authorization after token refresh"
        assert "401" not in str(excinfo.value)
        assert isinstance(excinfo.value.__cause__, _AvitoAuthError)
        assert [e["http_status"] for e in _events(hook)] == [200, 200]

    def test_two_http_401s_end_with_the_same_text(self):
        """The other pair the text has to fit: there the status really is 401."""
        hook = _make_hook_with_loki_and_token()

        with patch("requests.post", side_effect=[_mock_response(401)] * 2):
            with pytest.raises(AirflowException) as excinfo:
                hook._request_calls_page(0, _DT_FROM)

        assert str(excinfo.value) == "Avito API refused authorization after token refresh"
        assert [e["http_status"] for e in _events(hook)] == [401, 401]

    @pytest.mark.parametrize(
        "refusal",
        [
            lambda: _mock_response(401),
            lambda: _mock_response(
                200, {"result": {"error": {"code": 1002, "message": "unauthorized"}}}
            ),
        ],
        ids=["http_401", "code_in_the_body"],
    )
    def test_the_retry_after_a_refresh_holds_no_pause(self, refusal):
        """A minute paid on every refresh would buy a 429 that may not come.

        The quota may well have been spent, and the 429 that says so has a pause
        of its own; waiting before the retry pays for it in advance, every time.
        """
        hook = _make_hook_with_loki_and_token()

        answers = [refusal(), _mock_response(200, {"calls": []})]

        with patch("requests.post", side_effect=answers):
            with patch("time.sleep") as mock_sleep:
                hook._request_calls_page(0, _DT_FROM)

        mock_sleep.assert_not_called()

    def test_the_event_says_which_of_the_two_refusals_it_was(self):
        """Same outcome, different evidence: a status names one, a code the other."""
        hook = _make_hook_with_loki()

        with patch("requests.post", return_value=_mock_response(200, self._REFUSED)):
            with pytest.raises(_AvitoAuthError):
                hook._make_request("tok", 0, _DT_FROM)
        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(_AvitoAuthError):
                hook._make_request("tok", 0, _DT_FROM)

        in_body, over_http = _events(hook)
        assert in_body["outcome"] == over_http["outcome"] == "auth_error"
        assert (in_body["http_status"], in_body["error_code"]) == (200, 1002)
        assert (over_http["http_status"], over_http["error_code"]) == (401, None)


class TestFailingPushIsInert:
    def test_success_path_still_returns_the_body(self):
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = Exception("loki down")
        body = {"calls": [_sample_call()]}

        with patch("requests.post", return_value=_mock_response(200, body)):
            assert hook._make_request("tok", 0, _DT_FROM) == body

    def test_original_exception_reaches_the_caller_unchanged(self):
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = Exception("loki down")

        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(_AvitoAuthError, match="401 Unauthorized"):
                hook._make_request("tok", 0, _DT_FROM)

    def test_api_error_keeps_its_type_and_message(self):
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = Exception("loki down")
        resp = _mock_response(200, {"error": {"code": 1001, "message": "bad"}})

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        assert str(excinfo.value) == (
            "Avito API returned HTTP-200 with error: code 1001 (ошибка валидации): bad"
        )

    def test_the_push_failure_is_logged_as_a_type_without_a_traceback(self, caplog):
        """The Airflow log gets the kind of failure; a proxy URL in its text does not."""
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = requests.exceptions.ProxyError(
            "Cannot connect to proxy http://user:SEKRET@proxy:3128"
        )

        with caplog.at_level(logging.DEBUG, logger="airflow_provider_avito.hooks.avito"):
            with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
                hook._make_request("tok", 0, _DT_FROM)

        records = [
            r for r in caplog.records if r.name == "airflow_provider_avito.hooks.avito"
        ]
        assert len(records) == 1
        assert "ProxyError" in records[0].getMessage()
        assert "SEKRET" not in records[0].getMessage()
        assert records[0].exc_info is None


class TestInterruptedPushStopsTheTask:
    """A task-control exception raised while the event is pushed ends the task."""

    @pytest.mark.parametrize(
        "exc",
        [
            AirflowTaskTimeout("execution_timeout"),
            AirflowTaskTerminated("Task received SIGTERM signal"),
            KeyboardInterrupt(),
        ],
        ids=["task_timeout", "sigterm", "keyboard_interrupt"],
    )
    def test_interruption_on_the_success_path_reaches_the_caller(self, exc):
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = exc

        with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
            with pytest.raises(type(exc)):
                hook._make_request("tok", 0, _DT_FROM)

    def test_interruption_ends_the_attempt_that_was_already_failing(self):
        hook = _make_hook_with_loki()
        hook._loki.push.side_effect = AirflowTaskTerminated("Task received SIGTERM signal")

        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(AirflowTaskTerminated) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        # The attempt that was in flight stays visible as the interruption's context.
        assert isinstance(excinfo.value.__context__, _AvitoAuthError)

    @pytest.mark.parametrize(
        "exc",
        [
            AirflowTaskTimeout("execution_timeout"),
            AirflowTaskTerminated("Task received SIGTERM signal"),
            KeyboardInterrupt(),
        ],
        ids=["task_timeout", "sigterm", "keyboard_interrupt"],
    )
    def test_an_interrupted_attempt_is_not_pushed(self, exc, caplog):
        """A stop that cuts the request short is not held back by a push or a line.

        One guard governs both channels, so the attempt a stop cut short goes
        unreported in the task log as well.
        """
        hook = _make_hook_with_loki()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=exc):
                with pytest.raises(type(exc)) as excinfo:
                    hook._make_request("tok", 0, _DT_FROM)

        hook._loki.push.assert_not_called()
        assert _attempt_lines(caplog) == []
        assert excinfo.value.args == exc.args


class _ResponseSpy:
    """A response whose body reads are observable.

    The shared ``_mock_response`` assigns ``text`` as a plain attribute, so an
    assertion that the body went untouched would hold whatever the code did;
    here every read of ``text`` or ``content`` is counted, and the reads of
    ``content`` — the channel the event's body comes through — separately as
    well.
    """

    def __init__(
        self,
        status_code: int,
        json_data: object | None = None,
        headers: dict | None = None,
        json_error: BaseException | None = None,
    ) -> None:
        self.status_code = status_code
        self._json = {} if json_data is None else json_data
        self._json_error = json_error
        self.headers = headers or {}
        self._raw = json.dumps(self._json, ensure_ascii=False).encode()
        self.body_reads = 0
        self.content_reads = 0

    def json(self) -> object:
        if self._json_error is not None:
            raise self._json_error
        return self._json

    @property
    def text(self) -> str:
        self.body_reads += 1
        return self._raw.decode()

    @property
    def content(self) -> bytes:
        self.body_reads += 1
        self.content_reads += 1
        return self._raw


class TestBodyIsReadOnlyForAnEventThatTravels:
    """The body is read where the event is pushed, and nowhere else."""

    def test_diagnostics_off_leaves_the_body_alone(self):
        """A success path: `.text` and `.content` belong to diagnostics alone.

        Every branch that reads a body for its own purposes goes through
        `.json()`, so with no sink configured the raw answer is never touched.
        """
        hook = _make_hook()
        assert hook._loki is None
        resp = _ResponseSpy(200, {"calls": [_sample_call()]})

        with patch("requests.post", return_value=resp):
            hook._make_request("tok", 0, _DT_FROM)

        assert resp.body_reads == 0

    def test_a_stop_after_the_response_arrived_leaves_the_body_alone(self):
        """The response is in hand, so skipping the read is a decision, not an accident."""
        hook = _make_hook_with_loki()
        resp = _ResponseSpy(
            200, {"calls": []}, json_error=AirflowTaskTerminated("SIGTERM")
        )

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowTaskTerminated):
                hook._make_request("tok", 0, _DT_FROM)

        assert resp.body_reads == 0
        hook._loki.push.assert_not_called()

    def test_a_sink_that_gave_up_is_not_answered_with_a_body_it_would_drop(self):
        """The circuit breaker fires once, and the attempts after it cost nothing.

        A disabled client drops the event on arrival, so filling one in would
        be the same held-up attempt for the same nothing.
        """
        hook = _make_hook()
        hook._loki = LokiClient(conn_id="loki_test")
        first, second = _ResponseSpy(400, {"e": 1}), _ResponseSpy(400, {"e": 2})

        with patch(
            "airflow.hooks.base.BaseHook.get_connection",
            side_effect=Exception("no such connection"),
        ):
            for resp in (first, second):
                with patch("requests.post", return_value=resp):
                    with pytest.raises(AirflowException):
                        hook._make_request("tok", 0, _DT_FROM)

        assert not hook._loki.enabled
        # `.content` is what the event's body costs, and only the attempt whose
        # event travels pays it; the 4xx exception message is parsed out of
        # `.json()`, so it takes no slice of `.text` of its own.
        assert (first.body_reads - first.content_reads, second.body_reads) == (0, 0)
        assert first.content_reads > 0
        assert second.content_reads == 0

    def test_a_network_error_reports_no_body_of_the_previous_attempt(self):
        """`resp` belongs to the attempt: the retry that never answered has none."""
        hook = _make_hook_with_loki()
        failure = requests.RequestException("connection reset")
        body = '{"error": "service unavailable"}'
        answered = _mock_response(503)
        answered.text = body
        answered.content = body.encode()

        with patch("requests.post", side_effect=[answered, failure]):
            with patch("time.sleep"):
                with pytest.raises(AirflowException):
                    hook._make_request("tok", 0, _DT_FROM)

        first, second = _events(hook)
        assert first["outcome"] == "retryable_error"
        assert first["response_body"] == body
        assert second["outcome"] == "network_error"
        assert second["response_body"] is None


class TestTheHttpErrorBranchTellsTheRefusalItGot:
    """A 4xx says what the server refused, in the same parsed terms as any other attempt."""

    def test_a_recognised_error_reaches_the_message_as_code_and_text(self):
        hook = _make_hook()
        body = _body_error(1001, "поле dateTimeFrom обязательно")
        body["result"]["marker"] = "MARK-4XX"

        with patch("requests.post", return_value=_mock_response(400, body)):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        assert str(excinfo.value) == (
            f"Avito API error 400 for {_CALLS_URL}: "
            "code 1001 (ошибка валидации): поле dateTimeFrom обязательно"
        )
        # Only the parsed fields travel: the rest of the body stays behind.
        assert "MARK-4XX" not in str(excinfo.value)

    def test_the_same_refusal_reaches_the_event_and_the_task_log(self, caplog):
        """One refusal, three tellings: a dashboard grouping by code sees this one too."""
        hook = _make_hook_with_loki()
        body = _body_error(1001, "поле обязательно")

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(400, body)):
                with pytest.raises(AirflowException):
                    hook._make_request("tok", 0, _DT_FROM)

        event = _only_event(hook)
        assert (event["error_code"], event["error_message"]) == (1001, "поле обязательно")
        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 400, "
            "code 1001 (ошибка валидации): поле обязательно"
        ]

    def test_a_body_naming_no_error_leaves_the_message_with_its_status(self):
        """A body that parses and names no error adds nothing to the status."""
        hook = _make_hook()
        resp = _ResponseSpy(400, "<html><body>502 Bad Gateway</body></html>")

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        assert str(excinfo.value) == f"Avito API error 400 for {_CALLS_URL}"
        # The branch takes no slice of `.text` for its message: the parsed
        # fields are read through `.json()` instead.
        assert resp.body_reads == 0

    def test_a_body_that_refuses_to_be_read_changes_neither_type_nor_cause(self):
        hook = _make_hook_with_loki()
        resp = _ResponseSpy(400, json_error=ValueError("no JSON here"))

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException) as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        assert str(excinfo.value) == f"Avito API error 400 for {_CALLS_URL}"
        event = _only_event(hook)
        assert event["outcome"] == "http_error"
        assert event["exception_type"] == "AirflowException"


#: Sits in the answers of the cases that expect a body, so the assertion reads
#: the response text rather than a request field that quotes the same values.
_BODY_MARK = "MARK-7B"


def _marked(payload: dict) -> dict:
    return {**payload, "note": _BODY_MARK}


def _undecodable_response() -> MagicMock:
    """An answer whose bytes are there but whose JSON decoding fails."""
    resp = _mock_response(200, _marked({}))
    resp.json.side_effect = json.JSONDecodeError("Expecting value", "", 0)
    return resp


class TestResponseBodyContract:
    """The level decides the body: an intelligible answer stays in the process."""

    @pytest.mark.parametrize(
        "offset, json_data",
        [(0, {"calls": [_sample_call()]}), (1000, {"calls": []})],
        ids=["page_with_records", "pagination_terminator"],
    )
    def test_an_intelligible_answer_carries_no_body_and_is_never_read(
        self, offset, json_data
    ):
        """Both halves of ``info``: records came back, or pagination ended."""
        hook = _make_hook_with_loki()
        resp = _ResponseSpy(200, json_data)

        with patch("requests.post", return_value=resp):
            hook._make_request("tok", offset, _DT_FROM)

        event = _only_event(hook)
        assert event["level"] == "info"
        assert event["response_body"] is None
        assert resp.body_reads == 0

    def test_a_body_that_echoes_the_token_carries_the_redaction_instead(self):
        """`response_body` is the second channel the token guarantee covers."""
        hook = _make_hook_with_loki()
        resp = _mock_response(400)
        resp.text = (
            f'{{"error": "Bearer {_JWT_TOKEN} rejected", "seen": "{_JWT_TOKEN}"}}'
        )
        resp.content = resp.text.encode()

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException):
                hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        body = _only_event(hook)["response_body"]
        assert _JWT_TOKEN not in body
        assert body.count(_TOKEN_REDACTED) == 2

    def test_a_token_quoted_back_in_the_api_error_reaches_error_message(self):
        """The declared boundary of the guarantee, asserted so it reads as a decision.

        Fields derived from the server's own error — ``error_message`` and the
        rate-limit pair — are recorded as they arrive.  Such a message answers
        the very request that carried the token, so by the time it exists the
        token has as a rule already been rejected.

        Code ``401`` in the body is an authorization code, so the attempt leaves
        through ``_AvitoAuthError``; the boundary the test is about holds on
        that path just as it does on the others.
        """
        hook = _make_hook_with_loki()
        error = {"code": 401, "message": f"token {_JWT_TOKEN} is not valid"}
        resp = _mock_response(200, {"calls": [], "error": error})

        with patch("requests.post", return_value=resp):
            with pytest.raises(_AvitoAuthError):
                hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        event = _only_event(hook)
        assert event["outcome"] == "auth_error"
        assert _JWT_TOKEN in event["error_message"]
        # The two channels the guarantee does cover stay clean on the same event.
        assert _JWT_TOKEN not in event["request_headers"]["Authorization"]
        assert _JWT_TOKEN not in event["response_body"]

    def test_a_body_past_the_limit_travels_cut(self):
        hook = _make_hook_with_loki()
        resp = _mock_response(400)
        resp.text = "x" * (_BODY_LIMIT * 2)
        resp.content = resp.text.encode()

        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException):
                hook._make_request("tok", 0, _DT_FROM)

        body = _only_event(hook)["response_body"]
        assert len(body) == _BODY_LIMIT
        assert body.endswith(_TRUNCATED_SUFFIX)


class _BytelessResponse:
    """An answer whose status and text are there, but whose bytes cannot be read.

    Stands for a connection that dies between the headers and the body: the
    event is still built and still travels, and the body it could not get is
    reported as the absence of a value.
    """

    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        self.headers: dict = {}
        self.text = "{}"

    def json(self) -> dict:
        return {}

    @property
    def content(self) -> bytes:
        raise requests.ConnectionError("connection reset")


class _Case(NamedTuple):
    """One row of the contract: an attempt, the event it leaves and what escapes.

    ``id`` names the row in the parametrize ids, ``offset`` and ``after_refresh``
    place the request, ``answers`` builds the sequence ``requests.post`` replies
    with, and ``index`` picks the event of the run to read.  ``outcome``,
    ``level`` and ``body_travels`` are what that event must say; ``raises`` is
    the exception the call ends in, ``None`` where it returns.
    """

    id: str
    offset: int
    after_refresh: bool
    answers: Callable[[], list]
    index: int
    outcome: str
    level: str
    body_travels: bool
    raises: type[BaseException] | None


#: The contract read as rows: for every outcome an attempt can end in, the
#: level it carries, whether the raw answer travels with it, and what the
#: caller sees.
_LEVEL_AND_BODY = [
    _Case(
        id="page_with_records",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(200, {"calls": [_sample_call()]})],
        index=0,
        outcome="success",
        level="info",
        body_travels=False,
        raises=None,
    ),
    _Case(
        id="pagination_terminator",
        offset=1000,
        after_refresh=False,
        answers=lambda: [_mock_response(200, {"calls": []})],
        index=0,
        outcome="success",
        level="info",
        body_travels=False,
        raises=None,
    ),
    _Case(
        id="empty_first_page",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(200, _marked({"calls": []}))],
        index=0,
        outcome="success",
        level="warn",
        body_travels=True,
        raises=None,
    ),
    _Case(
        id="auth_error_before_the_refresh",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(401, _marked({}))],
        index=0,
        outcome="auth_error",
        level="warn",
        body_travels=True,
        raises=_AvitoAuthError,
    ),
    _Case(
        id="auth_error_after_the_refresh",
        offset=0,
        after_refresh=True,
        answers=lambda: [_mock_response(401, _marked({}))],
        index=0,
        outcome="auth_error",
        level="error",
        body_travels=True,
        raises=_AvitoAuthError,
    ),
    _Case(
        id="empty_shape_on_the_first_page",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(200, _marked({}))],
        index=0,
        outcome="empty_shape",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="empty_shape_past_the_first_page",
        offset=1000,
        after_refresh=False,
        answers=lambda: [_mock_response(200, _marked({}))],
        index=0,
        outcome="empty_shape",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="api_error",
        offset=0,
        after_refresh=False,
        answers=lambda: [
            # A fatal code, so one answer covers the whole call.
            _mock_response(200, _marked({"calls": [], "error": {"code": 1001, "message": "no"}}))
        ],
        index=0,
        outcome="api_error",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="api_error_with_attempts_left",
        offset=0,
        after_refresh=False,
        answers=lambda: [
            # A retryable code, so the attempt has a repeat ahead of it.
            _mock_response(200, _marked({"result": {"error": {"code": 1003, "message": "t"}}})),
            _mock_response(200, {"calls": [_sample_call()]}),
        ],
        index=0,
        outcome="api_error",
        level="warn",
        body_travels=True,
        raises=None,
    ),
    _Case(
        id="invalid_json",
        offset=0,
        after_refresh=False,
        answers=lambda: [_undecodable_response()],
        index=0,
        outcome="invalid_json",
        level="error",
        body_travels=True,
        raises=json.JSONDecodeError,
    ),
    _Case(
        id="http_error",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(400, _marked({}))],
        index=0,
        outcome="http_error",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="retryable_with_attempts_left",
        offset=0,
        after_refresh=False,
        answers=lambda: [
            _mock_response(503, _marked({})),
            _mock_response(200, {"calls": [_sample_call()]}),
        ],
        index=0,
        outcome="retryable_error",
        level="warn",
        body_travels=True,
        raises=None,
    ),
    _Case(
        id="retryable_exhausted",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(503, _marked({})) for _ in range(4)],
        index=-1,
        outcome="retryable_error",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="unexpected_error",
        offset=0,
        after_refresh=False,
        answers=lambda: [_mock_response(200, ["a", _BODY_MARK])],
        index=0,
        outcome="unexpected_error",
        level="error",
        body_travels=True,
        raises=AirflowException,
    ),
    _Case(
        id="network_error",
        offset=0,
        after_refresh=False,
        answers=lambda: [requests.ConnectTimeout("timed out")],
        index=0,
        outcome="network_error",
        level="error",
        body_travels=False,
        raises=AirflowException,
    ),
    _Case(
        id="an_answer_whose_bytes_are_gone",
        offset=0,
        after_refresh=False,
        answers=lambda: [_BytelessResponse(400)],
        index=0,
        outcome="http_error",
        level="error",
        body_travels=False,
        raises=AirflowException,
    ),
]


class TestLevelAndBodyAgreeOnEveryOutcome:
    """The contract table read end to end: every outcome, its level and its body.

    One row is one whole answer to "what does this attempt do": the level it
    reports, whether the raw answer travels with it, and what the caller is
    left holding — so a moved row shows up as a mismatched pair rather than as
    a test nobody wrote.
    """

    def test_the_table_covers_every_outcome_an_attempt_can_reach(self):
        """A new outcome has to be given a level and a body policy, not just a name."""
        covered = {case.outcome for case in _LEVEL_AND_BODY}

        assert covered == set(_ALL_OUTCOMES) - {_OUTCOME_UNKNOWN}
        assert {case.level for case in _LEVEL_AND_BODY} == {"info", "warn", "error"}

    @pytest.mark.parametrize(
        "case", _LEVEL_AND_BODY, ids=[case.id for case in _LEVEL_AND_BODY]
    )
    def test_the_level_decides_whether_the_answer_travels(self, case):
        hook = _make_hook_with_loki()

        with patch("requests.post", side_effect=case.answers()):
            with patch("time.sleep"):
                with pytest.raises(case.raises) if case.raises else nullcontext():
                    hook._make_request(
                        "tok", case.offset, _DT_FROM, after_refresh=case.after_refresh
                    )

        event = _events(hook)[case.index]
        assert (event["outcome"], event["level"]) == (case.outcome, case.level)
        if case.body_travels:
            assert _BODY_MARK in event["response_body"]
        else:
            assert event["response_body"] is None


class TestABrokenHelperOnlyCostsTheEvent:
    """A defect in a reporting helper drops the event and the line, and nothing else.

    The task log and Loki are the two channels an attempt reports through, and
    both are written where an exception is already in flight: a helper of either
    that answers with code of its own may not become the failure the caller
    sees.
    """

    @pytest.mark.parametrize(
        "helper",
        ["_event_level", "_bounded_body", "_log_attempt", "_attempt_reason"],
        ids=["level", "body", "log_attempt", "attempt_reason"],
    )
    def test_the_original_exception_reaches_the_caller(self, helper):
        hook = _make_hook_with_loki()
        target = f"airflow_provider_avito.hooks.avito.{helper}"

        with patch(target, side_effect=RuntimeError("helper is broken")):
            with patch("requests.post", return_value=_mock_response(401)):
                with pytest.raises(_AvitoAuthError, match="401 Unauthorized") as excinfo:
                    hook._make_request("tok", 0, _DT_FROM)

        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None
        hook._loki.push.assert_not_called()

    def test_the_success_path_still_returns_the_body(self):
        hook = _make_hook_with_loki()
        body = {"calls": [_sample_call()]}

        with patch(
            "airflow_provider_avito.hooks.avito._event_level",
            side_effect=RuntimeError("helper is broken"),
        ):
            with patch("requests.post", return_value=_mock_response(200, body)):
                assert hook._make_request("tok", 0, _DT_FROM) == body

        hook._loki.push.assert_not_called()

    def test_a_sink_that_offers_push_alone_still_receives_the_event(self):
        """`loki=` is a constructor argument, and `push` is all it ever had to answer."""
        pushed = []

        class PushOnlySink:
            def push(self, event: dict) -> None:
                pushed.append(event)

        hook = _make_hook()
        hook._loki = PushOnlySink()

        with patch("requests.post", return_value=_mock_response(400, {"e": 1})):
            with pytest.raises(AirflowException, match="Avito API error 400"):
                hook._make_request("tok", 0, _DT_FROM)

        assert len(pushed) == 1
        assert pushed[0]["outcome"] == "http_error"

    def test_a_sink_that_answers_enabled_with_code_of_its_own_costs_the_event(self):
        """Asking the sink anything happens where the answer cannot reach the caller."""

        class HostileSink:
            @property
            def enabled(self) -> bool:
                raise RuntimeError("sink is broken")

            def push(self, event: dict) -> None:
                raise AssertionError("push must not be reached")

        hook = _make_hook()
        hook._loki = HostileSink()

        with patch("requests.post", return_value=_mock_response(401)):
            with pytest.raises(_AvitoAuthError, match="401 Unauthorized") as excinfo:
                hook._make_request("tok", 0, _DT_FROM)

        assert excinfo.value.__cause__ is None
        assert excinfo.value.__context__ is None

    def test_a_broken_helper_is_logged_as_a_type(self, caplog):
        hook = _make_hook_with_loki()

        with caplog.at_level(logging.DEBUG, logger="airflow_provider_avito.hooks.avito"):
            with patch(
                "airflow_provider_avito.hooks.avito._event_level",
                side_effect=RuntimeError("helper is broken"),
            ):
                with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
                    hook._make_request("tok", 0, _DT_FROM)

        records = [
            r for r in caplog.records if r.name == "airflow_provider_avito.hooks.avito"
        ]
        assert len(records) == 1
        assert "RuntimeError" in records[0].getMessage()
        assert "helper is broken" not in records[0].getMessage()


# ---------------------------------------------------------------------------
# Test behaviour invariant: diagnostics never change what get_calls does
# ---------------------------------------------------------------------------


def _fingerprint(loki: object, answers: Callable[[], list]) -> tuple:
    """Run get_calls against a sequence of answers and describe what a caller sees.

    ``answers`` builds the sequence afresh on every call: a response is consumed
    by the run that reads it, and the same scenario is replayed once per Loki
    configuration.  ``_fetch_token`` answers from memory, so a token refresh
    takes no answer out of that sequence, and ``time.sleep`` is patched, so a
    backoff between attempts costs the test nothing.

    Returns either the returned records or the escaping exception's type, text
    and cause type — everything a caller (or an alert) can observe.
    """
    hook = _make_hook_with_loki_and_token(login="acct")
    hook._loki = loki

    with patch("requests.post", side_effect=answers()):
        with patch("time.sleep"):
            try:
                return ("returned", hook.get_calls("2026-06-09", "2026-06-09"))
            except BaseException as exc:  # the escaping exception is the subject
                return ("raised", type(exc), str(exc), type(exc.__cause__))


def _one_page(body: object) -> Callable[[], list]:
    """A scenario of a single HTTP-200 answer carrying *body*."""
    return lambda: [_mock_response(200, body)]


_BASELINE_BODIES = [
    ("empty_flat", {"calls": []}),
    ("empty_wrapped", {"result": {"calls": []}}),
    ("missing_calls", {"result": {}}),
    ("empty_body", {}),
    ("null_calls", {"calls": None}),
    ("null_result", {"result": None}),
    ("null_element", {"calls": [None]}),
    ("string_calls", {"calls": "abc"}),
    ("int_calls", {"calls": 5}),
    # A code no retry can change: one answer is the whole scenario.
    ("api_error", {"error": {"code": 1001, "message": "bad"}}),
    ("non_dict_body", ["a", "b"]),
]

#: Scenarios whose event is built with an exception already in flight and whose
#: body the level table sends to Loki, paired with the number of attempts each
#: one makes.  These are the paths the body read runs on; the two scenarios with
#: an answer of their own about the escaping exception have their own tests.
_FAILING_SCENARIOS = [
    ("http_error", lambda: [_mock_response(400, {"error": "bad request"})], 1),
    ("network_error", lambda: [requests.ConnectTimeout("timed out")], 1),
    ("retryable_exhausted", lambda: [_mock_response(503, {"e": 1}) for _ in range(4)], 4),
]


class TestBehaviourInvariant:
    def _assert_same_across_configurations(self, answers, attempts: int) -> tuple:
        disabled = _fingerprint(None, answers)
        working = _loki_mock()
        broken = _loki_mock()
        broken.push.side_effect = Exception("loki down")

        assert _fingerprint(working, answers) == disabled
        assert _fingerprint(broken, answers) == disabled
        assert working.push.call_count == attempts
        assert broken.push.call_count == attempts
        return disabled

    @pytest.mark.parametrize(
        "body", [b for _, b in _BASELINE_BODIES], ids=[i for i, _ in _BASELINE_BODIES]
    )
    def test_outcome_is_identical_across_loki_configurations(self, body):
        self._assert_same_across_configurations(_one_page(body), attempts=1)

    @pytest.mark.parametrize(
        "answers, attempts",
        [(a, n) for _, a, n in _FAILING_SCENARIOS],
        ids=[i for i, _, _ in _FAILING_SCENARIOS],
    )
    def test_a_failing_request_ends_the_same_way_whatever_loki_does(self, answers, attempts):
        """The paths that read the raw body: the read is invisible to the caller."""
        fingerprint = self._assert_same_across_configurations(answers, attempts)

        assert fingerprint[0] == "raised"

    def test_invalid_json_reaches_the_caller_as_the_decoder_raised_it(self):
        fingerprint = self._assert_same_across_configurations(
            lambda: [_undecodable_response()], attempts=1
        )

        assert fingerprint[0] == "raised"
        assert fingerprint[1] is json.JSONDecodeError

    def test_a_second_401_reaches_the_caller_with_its_cause(self):
        fingerprint = self._assert_same_across_configurations(
            lambda: [_mock_response(401), _mock_response(401)], attempts=2
        )

        assert fingerprint[1] is AirflowException
        assert fingerprint[2] == "Avito API refused authorization after token refresh"
        assert fingerprint[3] is _AvitoAuthError


_UNWRAP_BODIES = [
    ("flat", {"calls": [_sample_call()]}),
    ("wrapped", {"result": {"calls": [_sample_call()]}}),
    ("empty_flat", {"calls": []}),
    ("empty_wrapped", {"result": {"calls": []}}),
    ("missing_calls", {"result": {}}),
    ("empty_body", {}),
    ("null_calls", {"calls": None}),
    ("empty_string_calls", {"calls": ""}),
    ("empty_dict_calls", {"calls": {}}),
    ("string_calls", {"calls": "abc"}),
    ("dict_calls", {"calls": {"1": _sample_call()}}),
    ("int_calls", {"calls": 5}),
    ("wrapped_string_calls", {"result": {"calls": "ab"}}),
    ("null_result", {"result": None}),
    ("null_element", {"calls": [None]}),
    ("mixed_elements", {"calls": [_sample_call(), "x"]}),
    ("non_dict_body", ["a", "b"]),
]


class TestSummarizeCallsTracksGetCalls:
    """A body `_summarize_calls` calls unreadable never reaches `get_calls`.

    `_make_request` decides on that same answer, so the two cannot drift apart
    into a state where the diagnostics report one shape and the export reads
    another: every body whose `calls_shape_ok` is False ends the run instead.
    """

    @pytest.mark.parametrize(
        "body", [b for _, b in _UNWRAP_BODIES], ids=[i for i, _ in _UNWRAP_BODIES]
    )
    def test_an_unreadable_body_never_reaches_get_calls(self, body):
        hook = _make_hook_with_loki(login="acct")
        hook._token = "tok"
        hook._get_credentials = MagicMock(return_value=("cid", "csec"))
        pages = [_mock_response(200, body), _mock_response(200, {"calls": []})]
        shape_ok = _summarize_calls(body)[1]

        with patch("requests.post", side_effect=pages):
            with patch("time.sleep"):
                if shape_ok:
                    collected = hook.get_calls("2026-06-09", "2026-06-09")
                else:
                    with pytest.raises(AirflowException, match="no readable calls"):
                        hook.get_calls("2026-06-09", "2026-06-09")
                    collected = None

        event = _events(hook)[0]
        assert event["calls_shape_ok"] is shape_ok
        if collected is None:
            assert event["outcome"] in ("empty_shape", "unexpected_error")
        else:
            assert event["payload_kind"] == "dict"
            assert event["calls_count"] == len(collected)


# ---------------------------------------------------------------------------
# Test a whole run: the events an export leaves behind from first page to last
# ---------------------------------------------------------------------------


def _page(count: int, start_time: str = "2026-06-09T10:00:00+03:00") -> dict:
    """A page of *count* records in the wrapped shape the API answers with."""
    return {
        "result": {"calls": [_sample_call(i, start_time=start_time) for i in range(count)]}
    }


def _run_get_calls(responses: list) -> tuple[AvitoHook, list[dict]]:
    """Run a whole export against *responses* and return the hook and its records.

    Patches ``requests.post`` rather than ``_make_request``, so the run goes
    through the instrumented request and produces the events these tests are
    about.  ``time.sleep`` is patched because the endpoint's one-minute spacing
    between pages is real time, and ``_fetch_token`` answers from memory so a
    refresh takes no answer out of *responses*.
    """
    hook = _make_hook_with_loki_and_token(login="acct")

    with patch("requests.post", side_effect=responses):
        with patch("time.sleep"):
            return hook, hook.get_calls("2026-06-09", "2026-06-09")


class TestAWholeRunThroughGetCalls:
    """What an export leaves in Loki over a run, not what one attempt reports."""

    def test_a_routine_run_reports_intelligible_answers_and_no_bodies(self):
        """A full page, a short one and the terminator: three answers that are understood."""
        responses = [
            _mock_response(200, _page(_PAGE_LIMIT)),
            _mock_response(200, _page(3, start_time="2026-06-09T11:00:00+03:00")),
            _mock_response(200, {"result": {"calls": []}}),
        ]

        hook, collected = _run_get_calls(responses)

        assert len(collected) == _PAGE_LIMIT + 3
        events = _events(hook)
        assert [e["outcome"] for e in events] == ["success"] * 3
        assert [e["level"] for e in events] == ["info"] * 3
        assert [e["offset"] for e in events] == [0, _PAGE_LIMIT, 2 * _PAGE_LIMIT]
        assert all(e["response_body"] is None for e in events)
        # The request is readable off each event: method, address and the page it asked for.
        assert {e["request_method"] for e in events} == {"POST"}
        assert {e["request_url"] for e in events} == {
            "https://api.avito.ru/cpa/v2/callsByTime"
        }
        assert [e["request_body"]["offset"] for e in events] == [
            0,
            _PAGE_LIMIT,
            2 * _PAGE_LIMIT,
        ]
        assert {e["request_body"]["dateTimeFrom"] for e in events} == {_DT_FROM}
        for event in events:
            assert event["request_headers"]["Authorization"] == _MASKED_JWT
            assert _JWT_TOKEN not in json.dumps(event)

    def test_a_run_that_stops_on_records_past_the_period_reports_the_same(self):
        """Early-stop: the second page is entirely past ``date_to``, so the run ends there."""
        responses = [
            _mock_response(200, _page(_PAGE_LIMIT)),
            _mock_response(200, _page(4, start_time="2026-06-10T09:00:00+03:00")),
        ]

        hook, collected = _run_get_calls(responses)

        assert len(collected) == _PAGE_LIMIT
        events = _events(hook)
        assert len(events) == 2
        assert [e["outcome"] for e in events] == ["success", "success"]
        assert [e["level"] for e in events] == ["info", "info"]
        assert all(e["response_body"] is None for e in events)
        for event in events:
            assert event["request_headers"]["Authorization"] == _MASKED_JWT
            assert _JWT_TOKEN not in json.dumps(event)

    def test_a_token_that_expires_mid_pagination_costs_one_warning_and_a_fresh_mask(self):
        """The 401 lands past the first page, where a refreshed request is still routine.

        The level rule reads ``after_token_refresh`` and ``offset`` together:
        the expiry is a `warn`, and the page the fresh token brought back is the
        terminator, so it stays `info`.
        """
        responses = [
            _mock_response(200, _page(_PAGE_LIMIT)),
            _mock_response(401),
            _mock_response(200, {"result": {"calls": []}}),
        ]

        hook, collected = _run_get_calls(responses)

        assert len(collected) == _PAGE_LIMIT
        page, expired, terminator = _events(hook)
        assert [e["offset"] for e in (page, expired, terminator)] == [
            0,
            _PAGE_LIMIT,
            _PAGE_LIMIT,
        ]
        assert (expired["outcome"], expired["level"]) == ("auth_error", "warn")
        assert expired["after_token_refresh"] is False
        assert (terminator["outcome"], terminator["level"]) == ("success", "info")
        assert terminator["after_token_refresh"] is True
        # Each half of the cycle masks the token that made its own request.
        assert expired["request_headers"]["Authorization"] == _MASKED_JWT
        assert terminator["request_headers"]["Authorization"] == _MASKED_JWT_2

    def test_the_error_the_endpoint_hides_in_a_200_ends_the_run_instead_of_greening_it(self):
        """The answer this whole path exists for: four refusals, no zero, no file.

        Read end to end through `get_calls`, because `get_calls` is where the
        refusal would otherwise be read as an empty page.
        """
        refused = {"result": {"error": {"code": 1003, "message": "не удалось получить данные"}}}
        hook = _make_hook_with_loki_and_token(login="acct")

        with patch("requests.post", side_effect=[_mock_response(200, refused)] * 4):
            with patch("time.sleep") as mock_sleep:
                with pytest.raises(AirflowException) as excinfo:
                    hook.get_calls("2026-06-09", "2026-06-09")

        assert str(excinfo.value) == (
            "Avito API returned HTTP-200 with error: "
            "code 1003 (внутренняя ошибка Avito): не удалось получить данные"
        )
        assert _sleep_delays(mock_sleep) == [62, 62, 62]
        events = _events(hook)
        assert [e["outcome"] for e in events] == ["api_error"] * 4
        assert [e["level"] for e in events] == ["warn", "warn", "warn", "error"]
        assert {e["error_code"] for e in events} == {1003}

    def test_pagination_cut_short_ends_the_run_and_carries_the_body_that_cut_it(self):
        """A page nobody can read ends the export: a partial file would look complete."""
        responses = [
            _mock_response(200, _page(_PAGE_LIMIT)),
            _mock_response(200, _marked({"result": {}})),
        ]
        hook = _make_hook_with_loki_and_token(login="acct")

        with patch("requests.post", side_effect=responses):
            with patch("time.sleep"):
                with pytest.raises(AirflowException, match="no readable calls"):
                    hook.get_calls("2026-06-09", "2026-06-09")

        first, cut_short = _events(hook)
        assert (first["outcome"], first["level"]) == ("success", "info")
        assert cut_short["outcome"] == "empty_shape"
        assert cut_short["level"] == "error"
        assert cut_short["offset"] == _PAGE_LIMIT
        assert _BODY_MARK in cut_short["response_body"]
        # The body travels, the token still does not.
        assert _JWT_TOKEN not in cut_short["response_body"]
        assert cut_short["request_headers"]["Authorization"] == _MASKED_JWT


# ---------------------------------------------------------------------------
# Test account_id reaches the event end-to-end through get_calls
# ---------------------------------------------------------------------------


class TestEventAccountId:
    def test_single_form_login_reaches_the_event(self):
        hook = _make_hook_with_loki(login="X")
        hook._token = "tok"
        hook._get_credentials = MagicMock(return_value=("cid", "csec"))

        with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
            hook.get_calls("2026-06-09", "2026-06-09")

        assert _only_event(hook)["account_id"] == "X"

    def test_multi_form_selector_reaches_the_event(self):
        hook = AvitoHook(avito_conn_id="avito_test", account_id="acc2")
        hook._loki = _loki_mock()
        hook.get_connection = MagicMock(
            return_value=Connection(conn_id="avito_test", conn_type="http", extra="{}")
        )
        hook._token = "tok"
        hook._get_credentials = MagicMock(return_value=("c2", "s2"))

        with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
            hook.get_calls("2026-06-09", "2026-06-09")

        assert _only_event(hook)["account_id"] == "acc2"

    def test_second_get_calls_reports_the_new_login(self):
        """The account id is resolved per get_calls, so a changed login shows up."""
        hook = _make_hook_with_loki(login="X")
        hook._token = "tok"
        hook._get_credentials = MagicMock(return_value=("cid", "csec"))
        hook.get_connection = MagicMock(
            side_effect=[
                Connection(conn_id="avito_test", conn_type="http", login="X", extra="{}"),
                Connection(conn_id="avito_test", conn_type="http", login="Y", extra="{}"),
            ]
        )

        with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
            hook.get_calls("2026-06-09", "2026-06-09")
            hook.get_calls("2026-06-09", "2026-06-09")

        assert [e["account_id"] for e in _events(hook)] == ["X", "Y"]


# ---------------------------------------------------------------------------
# Test the chronicle an export leaves in the task log
# ---------------------------------------------------------------------------


class TestAttemptChronicle:
    """A minute of waiting reads as a chronicle: one line per attempt, with its reason."""

    def test_an_error_in_the_body_names_the_attempt_the_code_and_the_pause(self, caplog):
        hook = _make_hook()
        failed = _mock_response(200, _body_error(1003, "нет данных о звонках"))

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=[failed, _mock_response(200, {"calls": []})]):
                with patch("time.sleep"):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "code 1003 (внутренняя ошибка Avito): нет данных о звонках. Retrying in 62 s"
        ]

    def test_a_429_has_no_code_to_report_so_the_line_carries_none(self, caplog):
        """The parts of the line are fixed in order; the code part appears where a code is."""
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch(
                "requests.post",
                side_effect=[_mock_response(429), _mock_response(200, {"calls": []})],
            ):
                with patch("time.sleep"):
                    hook._make_request(_JWT_TOKEN, 1000, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=1000: attempt 1/4 failed — HTTP 429. Retrying in 62 s"
        ]

    def test_a_5xx_reports_the_rung_of_the_ladder_it_waits(self, caplog):
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch(
                "requests.post",
                side_effect=[_mock_response(502), _mock_response(200, {"calls": []})],
            ):
                with patch("time.sleep"):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 502. Retrying in 1 s"
        ]

    def test_the_pause_between_two_full_pages_is_announced(self, caplog):
        """The minute between pages is the other silence, and it says why it waits."""
        hook = _make_hook_with_loki_and_token()
        responses = [
            _mock_response(200, _page(_PAGE_LIMIT)),
            _mock_response(200, {"result": {"calls": []}}),
        ]

        with caplog.at_level(logging.INFO, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=responses):
                with patch("time.sleep"):
                    hook.get_calls("2026-06-09", "2026-06-09")

        info = [
            r.getMessage()
            for r in caplog.records
            if r.name == _AVITO_LOGGER and r.levelno == logging.INFO
        ]
        assert info[0] == (
            "Avito callsByTime: full page collected, waiting 62 s before offset=1000"
        )

    def test_the_last_attempt_is_in_the_log_too_and_promises_no_retry(self, caplog):
        """The attempt after which the task fails is the one whose reason is wanted most."""
        hook = _make_hook()
        failed = _mock_response(200, _body_error(1003, "нет данных о звонках"))

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=failed):
                with patch("time.sleep"):
                    with pytest.raises(AirflowException):
                        hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        lines = _attempt_lines(caplog)
        assert len(lines) == 4
        assert lines[-1] == (
            "Avito callsByTime offset=0: attempt 4/4 failed — HTTP 200, "
            "code 1003 (внутренняя ошибка Avito): нет данных о звонках"
        )
        assert "Retrying" not in lines[-1]
        assert all("Retrying in 62 s" in line for line in lines[:-1])

    def test_a_fatal_code_writes_one_line_and_promises_nothing(self, caplog):
        hook = _make_hook()
        refused = _mock_response(200, _body_error(1001, "bad"))

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=refused):
                with patch("time.sleep") as mock_sleep:
                    with pytest.raises(AirflowException):
                        hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        mock_sleep.assert_not_called()
        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "code 1001 (ошибка валидации): bad"
        ]

    def test_both_refusals_of_the_auth_cycle_are_on_the_record(self, caplog):
        """Both refusals — the HTTP one and the one in a 200 body — are on the record."""
        hook = _make_hook_with_loki_and_token()
        refused_in_body = _mock_response(200, _body_error(1002, "token expired"))

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=[_mock_response(401), refused_in_body]):
                with patch("time.sleep"):
                    with pytest.raises(AirflowException, match="after token refresh"):
                        hook._request_calls_page(0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 401",
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "code 1002 (ошибка авторизации): token expired",
        ]

    def test_a_body_without_a_readable_page_says_what_it_held_instead(self, caplog):
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(200, {"result": {}})):
                with pytest.raises(AirflowException):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "no readable calls (payload_kind=calls_absent)"
        ]

    def test_an_error_that_names_nothing_still_says_an_error_was_found(self, caplog):
        """Without this the line would carry a status and leave the reason out."""
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(200, _body_error(None, None))):
                with patch("time.sleep"):
                    with pytest.raises(AirflowException):
                        hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog)[0] == (
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "error with no code and no message. Retrying in 62 s"
        )

    def test_the_two_defects_that_share_a_label_read_differently(self, caplog):
        """`payload_kind=dict` covers both, so the count is what separates them."""
        hook = _make_hook()

        for body in ({"calls": None}, {"calls": [None]}):
            with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
                with patch("requests.post", return_value=_mock_response(200, body)):
                    with pytest.raises(AirflowException):
                        hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "no readable calls (payload_kind=dict)",
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "no readable calls (payload_kind=dict, calls_count=1)",
        ]

    def test_an_undecodable_answer_reports_where_it_broke(self, caplog):
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_undecodable_response()):
                with pytest.raises(ValueError):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — HTTP 200, "
            "invalid JSON (Expecting value: line 1 column 1 (char 0))"
        ]

    def test_an_answer_that_never_came_reports_the_kind_of_failure(self, caplog):
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=requests.ConnectionError("boom")):
                with pytest.raises(AirflowException):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == [
            "Avito callsByTime offset=0: attempt 1/4 failed — no response, ConnectionError"
        ]

    def test_a_page_that_came_back_leaves_no_line(self, caplog):
        """`success` is the one outcome with nothing to explain; get_calls counts it."""
        hook = _make_hook()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(200, {"calls": []})):
                hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _attempt_lines(caplog) == []

    @pytest.mark.parametrize(
        "responses, outcomes",
        [
            ([_mock_response(503)] * 4, {"retryable_error"}),
            ([_mock_response(200, _body_error(1003, "timeout"))] * 4, {"api_error"}),
            ([_mock_response(401)] * 2, {"auth_error"}),
            ([_mock_response(200, _body_error(1002, "expired"))] * 2, {"auth_error"}),
            ([_mock_response(200, {"result": {}})], {"empty_shape"}),
            ([_mock_response(200, [])], {"unexpected_error"}),
            ([_undecodable_response()], {"invalid_json"}),
            ([requests.ConnectionError("boom")], {"network_error"}),
            ([_mock_response(400)], {"http_error"}),
        ],
        ids=[
            "retryable_error",
            "api_error",
            "auth_error_over_http",
            "auth_error_in_the_body",
            "empty_shape",
            "unexpected_error",
            "invalid_json",
            "network_error",
            "http_error",
        ],
    )
    def test_every_attempt_without_a_page_leaves_exactly_one_line(
        self, responses, outcomes, caplog
    ):
        """The closed list, held to the events: as many lines as attempts that failed."""
        hook = _make_hook_with_loki_and_token()

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", side_effect=responses):
                with patch("time.sleep"):
                    with suppress(AirflowException, ValueError):
                        hook._request_calls_page(0, _DT_FROM)

        failed = [e for e in _events(hook) if e["outcome"] != "success"]
        assert {e["outcome"] for e in failed} == outcomes
        assert len(_attempt_lines(caplog)) == len(failed)


class TestWhatTheTaskLogIsAllowedToCarry:
    """Parsed fields only: the raw answer travels in the event, not in the log."""

    def test_a_long_message_reaches_the_log_bounded(self, caplog):
        hook = _make_hook()
        message = "м" * 400

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch(
                "requests.post", return_value=_mock_response(200, _body_error(1001, message))
            ):
                with pytest.raises(AirflowException):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        line = _attempt_lines(caplog)[0]
        assert message not in line
        assert "м" * 299 + "…" in line

    def test_nothing_but_the_code_and_the_message_leaves_the_body(self, caplog):
        """A mark next to the error and inside `calls` stays in Loki's channel."""
        hook = _make_hook()
        body = {
            "result": {
                "error": {"code": 1003, "message": "backend timed out", "details": _BODY_MARK},
                "calls": [{"id": 1, "note": _BODY_MARK}],
            }
        }

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(200, body)):
                with patch("time.sleep"):
                    with pytest.raises(AirflowException):
                        hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        text = "\n".join(_attempt_lines(caplog))
        assert _BODY_MARK not in text
        assert "1003" in text
        assert "backend timed out" in text
        assert "offset=0" in text
        # The request carries more than its offset; the line names only that.
        assert _DT_FROM not in text
        assert _JWT_TOKEN not in text

    def test_a_message_cannot_forge_a_second_attempt(self, caplog):
        """One unsuccessful attempt, one line: the server does not place the breaks."""
        hook = _make_hook()
        forged = "timed out\nAvito callsByTime offset=0: attempt 9/4 failed — never happened"

        refused = _mock_response(200, _body_error(1001, forged))

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=refused):
                with pytest.raises(AirflowException) as excinfo:
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        lines = _attempt_lines(caplog)
        assert len(lines) == 1
        assert "\n" not in lines[0]
        # The words the server wrote still travel — inside the one line.
        assert "attempt 9/4 failed — never happened" in lines[0]
        assert "\n" not in str(excinfo.value)

    def test_a_token_quoted_back_by_the_server_reaches_the_log(self, caplog):
        """A deliberate boundary, not an oversight: by then the token is already refused.

        The reasoning is the one that already admits it to ``error_message``
        (CONTEXT.md): the message answers a request this very token made.
        """
        hook = _make_hook()
        echo = f"token {_JWT_TOKEN} is not valid"

        with caplog.at_level(logging.WARNING, logger=_AVITO_LOGGER):
            with patch("requests.post", return_value=_mock_response(200, _body_error(1002, echo))):
                with pytest.raises(_AvitoAuthError):
                    hook._make_request(_JWT_TOKEN, 0, _DT_FROM)

        assert _JWT_TOKEN in _attempt_lines(caplog)[0]
