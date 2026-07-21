from __future__ import annotations

import json
from unittest.mock import MagicMock, patch

import pytest
from airflow.exceptions import AirflowException
from airflow.models import Connection

from airflow_provider_avito.hooks.avito import (
    CALL_FIELDS,
    Account,
    AvitoHook,
    get_accounts,
    parse_connection,
)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_hook(extra: dict | None = None) -> AvitoHook:
    hook = AvitoHook(avito_conn_id="avito_test")
    conn = Connection(
        conn_id="avito_test",
        conn_type="http",
        extra=json.dumps(extra or {"client_id": "cid", "client_secret": "csec"}),
    )
    hook.get_connection = MagicMock(return_value=conn)
    return hook


def _make_hook_with_token() -> AvitoHook:
    hook = _make_hook()
    hook._token = "tok"
    hook._get_credentials = MagicMock(return_value=("cid", "csec"))
    return hook


def _mock_response(status_code: int, json_data: dict | None = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    resp.json.return_value = json_data if json_data is not None else {}
    resp.text = str(json_data)
    return resp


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
    def test_call_fields_starts_with_cabinet_id(self):
        assert CALL_FIELDS[0] == "cabinet_id"
        assert len(CALL_FIELDS) == 18

    def test_full_record_18_fields(self):
        hook = _make_hook()
        raw = _sample_call()
        record = hook._map_record(raw, None)
        assert len(record) == 18
        assert record["cabinet_id"] is None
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

    def test_cabinet_id_is_required_argument(self):
        """cabinet_id has no default — locks the signature against a future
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
# Test _resolve_cabinet_id
# ---------------------------------------------------------------------------


class TestResolveCabinetId:
    def test_multi_form_returns_selected_account_client_id(self):
        """Multi-account form: cabinet_id is the selected account's client_id."""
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
        assert hook._resolve_cabinet_id() == "c2"

    def test_single_form_returns_top_level_client_id(self):
        """Single form: cabinet_id is the top-level client_id."""
        hook = _make_hook({"client_id": "cid", "client_secret": "csec"})
        assert hook._resolve_cabinet_id() == "cid"

    def test_connection_error_propagates(self):
        """get_connection/_get_credentials raises → exception propagates (not None)."""
        from airflow.exceptions import AirflowNotFoundException

        hook = AvitoHook(avito_conn_id="avito_test")
        hook.get_connection = MagicMock(
            side_effect=AirflowNotFoundException("connection not found")
        )
        with pytest.raises(AirflowNotFoundException, match="not found"):
            hook._resolve_cabinet_id()

    def test_missing_credentials_raises(self):
        """No client_id/secret → _get_credentials raises → _resolve_cabinet_id raises."""
        hook = _make_hook({"some_other_key": "value"})
        with pytest.raises(AirflowException, match="client_id"):
            hook._resolve_cabinet_id()

    def test_non_string_client_id_coerced_to_str(self):
        """A non-string client_id in extra → cabinet_id is coerced to str."""
        hook = _make_hook({"client_id": 12345, "client_secret": "csec"})
        result = hook._resolve_cabinet_id()
        assert isinstance(result, str)
        assert result == "12345"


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

    def test_cabinet_id_is_client_id(self):
        """get_calls stamps cabinet_id (first key) from the account's client_id."""
        hook = _make_hook_with_token()  # _get_credentials mocked → ("cid", "csec")
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_request_calls_page", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1
        assert result[0]["cabinet_id"] == "cid"
        assert tuple(result[0].keys())[0] == "cabinet_id"

    def test_cabinet_id_from_single_form_client_id(self):
        """Single form: cabinet_id resolved to the top-level client_id."""
        hook = _make_hook({"client_id": "single_cid", "client_secret": "csec"})
        hook._token = "tok"
        page1 = {"calls": [_sample_call(1, "2026-06-09T10:00:00+03:00")], "error": None}
        page2 = {"calls": [], "error": None}

        with patch.object(hook, "_request_calls_page", side_effect=[page1, page2]):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert result[0]["cabinet_id"] == "single_cid"

    def test_cabinet_id_from_multi_form_client_id(self):
        """Multi-account form, real _get_credentials: cabinet_id is the selected
        account's client_id and the first key of each record."""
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
        assert result[0]["cabinet_id"] == "c2"
        assert tuple(result[0].keys())[0] == "cabinet_id"

    def test_connection_read_once_shared_cache(self):
        """_resolve_cabinet_id and the real _request_calls_page share
        self._credentials → _get_credentials is invoked exactly once per
        get_calls (guards against a double connection-read regression).
        """
        hook = _make_hook_with_token()  # _get_credentials mocked → ("cid", "csec")
        empty_page = {"calls": [], "error": None}

        with patch.object(hook, "_make_request", return_value=empty_page):
            with patch("time.sleep"):
                result = hook.get_calls("2026-06-09", "2026-06-09")

        assert result == []
        hook._get_credentials.assert_called_once()

    def test_resolve_cabinet_id_called_once(self):
        """_resolve_cabinet_id is invoked exactly once per get_calls (not per record)."""
        hook = _make_hook_with_token()
        calls_page1 = [_sample_call(i, "2026-06-09T10:00:00+03:00") for i in range(1000)]
        page1 = {"calls": calls_page1, "error": None}
        page2 = {"calls": [_sample_call(1001, "2026-06-09T11:00:00+03:00")], "error": None}
        page3 = {"calls": [], "error": None}

        with patch.object(hook, "_resolve_cabinet_id", return_value="acc1") as mock_resolve:
            with patch.object(hook, "_request_calls_page", side_effect=[page1, page2, page3]):
                with patch("time.sleep"):
                    result = hook.get_calls("2026-06-09", "2026-06-09")

        assert len(result) == 1001
        assert all(r["cabinet_id"] == "acc1" for r in result)
        mock_resolve.assert_called_once()

    def test_connection_error_aborts_get_calls(self):
        """A credential-resolution failure propagates out of get_calls and no
        network request is issued."""
        from airflow.exceptions import AirflowNotFoundException

        hook = _make_hook_with_token()
        hook._get_credentials = MagicMock(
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
