from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
import requests
from airflow.exceptions import AirflowException
from airflow.models import Connection

from airflow_provider_avito.hooks.avito import (
    CALL_FIELDS,
    Account,
    AvitoHook,
    _bounded_header,
    _decoder_position,
    _record_exception,
    _summarize_calls,
    _summarize_error,
    _truncate,
    get_accounts,
    parse_connection,
)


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
    resp.headers = headers or {}
    return resp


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
        hook = _make_hook()
        resp = _mock_response(200, {"calls": [], "error": {"code": 1002, "message": "bad"}})
        with patch("requests.post", return_value=resp):
            with pytest.raises(AirflowException, match="error"):
                hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")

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
                with pytest.raises(AirflowException, match="503"):
                    hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")

    def test_retries_on_429(self):
        hook = _make_hook()
        fail = _mock_response(429)
        ok = _mock_response(200, {"calls": [], "error": None})
        with patch("requests.post", side_effect=[fail, ok]):
            with patch("time.sleep"):
                result = hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        assert result == {"calls": [], "error": None}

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

    def test_sleep_backoff_delays(self):
        from airflow_provider_avito.hooks.avito import _BACKOFF_DELAYS

        hook = _make_hook()
        fails = [_mock_response(503)] * len(_BACKOFF_DELAYS)
        ok = _mock_response(200, {"calls": [], "error": None})
        with patch("requests.post", side_effect=fails + [ok]):
            with patch("time.sleep") as mock_sleep:
                hook._make_request("tok", 0, "2026-06-09T00:00:00+03:00")
        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert sleep_calls == _BACKOFF_DELAYS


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
        # Sleep only called between full pages (page1→page2), not after partial page2
        assert mock_sleep.call_count == 1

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
# Test _summarize_calls (diagnostics only — never influences control flow)
# ---------------------------------------------------------------------------


class TestSummarizeCalls:
    def test_flat_shape_with_one_record(self):
        assert _summarize_calls({"calls": [{"id": 1}]}) == (1, True, "dict")

    def test_result_wrapped_empty_page(self):
        assert _summarize_calls({"result": {"calls": []}}) == (0, True, "dict")

    def test_missing_calls_key(self):
        assert _summarize_calls({"result": {}}) == (None, False, "dict")
        assert _summarize_calls({}) == (None, False, "dict")

    def test_empty_calls_value_reads_as_an_empty_page(self):
        """get_calls substitutes an empty page for a falsy `calls`, so it is `dict`."""
        assert _summarize_calls({"calls": None}) == (None, False, "dict")
        assert _summarize_calls({"calls": ""}) == (None, False, "dict")
        assert _summarize_calls({"calls": {}}) == (None, False, "dict")
        assert _summarize_calls({"calls": 0}) == (None, False, "dict")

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
        """payload_kind is one of four constants, never derived from the body."""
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
        assert kinds <= {"dict", "calls_non_list", "result_non_dict", "non_dict"}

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
