from __future__ import annotations

import csv
import json
import os
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from airflow_provider_avito.hooks.avito import AvitoHook, CALL_FIELDS
from airflow_provider_avito.operators.calls import AvitoCallsOperator, _CSV_FIELDS


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_operator(**kwargs) -> AvitoCallsOperator:
    defaults = dict(
        avito_conn_id="avito_test",
        date_from="2026-06-01",
        date_to="2026-06-03",
        task_id="test_task",
    )
    defaults.update(kwargs)
    return AvitoCallsOperator(**defaults)


def _make_context(
    run_id: str = "manual__2026-06-01T00:00:00+00:00",
    ti: SimpleNamespace | None = None,
) -> dict:
    context = {
        "run_id": run_id,
        "dag_run": SimpleNamespace(start_date=datetime(2026, 6, 1, 12, 0, 0)),
    }
    if ti is not None:
        context["ti"] = ti
    return context


def _make_ti(try_number: int = 2, map_index: int = -1) -> SimpleNamespace:
    return SimpleNamespace(try_number=try_number, map_index=map_index)


def _make_record(date: str, call_id: int = 1, account_id: str | None = "acc1") -> dict:
    return {
        "account_id": account_id,
        "id": call_id,
        "buyer_phone": "+70000000001",
        "seller_phone": "+70000000002",
        "virtual_phone": "+70000000003",
        "create_time": f"{date}T10:00:00+03:00",
        "start_time": f"{date}T10:01:00+03:00",
        "date": date,
        "duration": 60,
        "waiting_duration": 5.0,
        "price": 10000,
        "price_rub": 100.0,
        "status_id": 0,
        "status": "Целевой",
        "item_id": 999,
        "group_title": "Test Group",
        "is_arbitrage_available": False,
        "record_url": "https://example.com/record.mp3",
    }


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


def test_operator_execute_single_day(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    records = [_make_record("2026-06-01", 1), _make_record("2026-06-01", 2)]

    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 1
    assert result[0]["date"] == "2026-06-01"
    assert os.path.exists(result[0]["path"])
    assert result[0]["snapshot_ts"] is None


def test_operator_execute_multi_day(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))
    # Deliberately pass records in reverse date order to exercise sorted() in execute()
    records = [
        _make_record("2026-06-03", 3),
        _make_record("2026-06-01", 1),
        _make_record("2026-06-02", 2),
    ]

    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 3
    dates = [r["date"] for r in result]
    assert dates == ["2026-06-01", "2026-06-02", "2026-06-03"]
    for entry in result:
        assert os.path.exists(entry["path"])
        assert entry["snapshot_ts"] is None


def test_operator_execute_empty(tmp_path):
    op = _make_operator(base_dir=str(tmp_path))

    with patch.object(AvitoHook, "get_calls", return_value=[]):
        result = op.execute(_make_context())

    assert result == []


def test_operator_skip_empty_days(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), date_from="2026-06-01", date_to="2026-06-05")
    records = [
        _make_record("2026-06-01", 1),
        _make_record("2026-06-03", 2),
    ]

    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 2
    assert {r["date"] for r in result} == {"2026-06-01", "2026-06-03"}


def test_operator_json_output(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    record = _make_record("2026-06-01", 1, account_id="acc42")

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    lines = open(path, encoding="utf-8").readlines()
    assert len(lines) == 1
    parsed = json.loads(lines[0])
    assert parsed["id"] == 1
    assert parsed["date"] == "2026-06-01"
    # account_id must be present and the very first key in the JSON object
    assert next(iter(parsed)) == "account_id"
    assert parsed["account_id"] == "acc42"


def test_operator_json_account_id_null(tmp_path):
    """account_id=None must be written as JSON null and stay the first key.

    Tests the operator's writer/serializer in isolation. A single-form
    connection without a login intentionally yields account_id=None, so the
    hook can emit None and the serializer must handle it (JSON null).
    """
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    record = _make_record("2026-06-01", 1, account_id=None)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    line = open(path, encoding="utf-8").readline()
    parsed = json.loads(line)
    assert next(iter(parsed)) == "account_id"
    assert parsed["account_id"] is None
    assert '"account_id": null' in line


def test_operator_csv_output(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), output_format="csv")
    record = _make_record("2026-06-01", 42, account_id="acc42")

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    assert path.endswith(".csv")
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    assert len(rows) == 1
    assert rows[0]["id"] == "42"
    assert rows[0]["date"] == "2026-06-01"
    # Verify CSV headers match exactly — both content and order
    assert reader.fieldnames == _CSV_FIELDS
    # account_id must be the first column and carry the value
    assert reader.fieldnames[0] == "account_id"
    assert rows[0]["account_id"] == "acc42"


def test_operator_csv_account_id_none_empty(tmp_path):
    """account_id=None must appear as an empty string in the first CSV column.

    Tests the operator's writer/serializer in isolation. A single-form
    connection without a login intentionally yields account_id=None, so the
    hook can emit None and the serializer must handle it (empty CSV cell).
    """
    op = _make_operator(base_dir=str(tmp_path), output_format="csv")
    record = _make_record("2026-06-01", 1, account_id=None)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    assert reader.fieldnames[0] == "account_id"
    assert rows[0]["account_id"] == ""


def test_operator_invalid_format():
    with pytest.raises(ValueError, match="output_format"):
        _make_operator(output_format="xlsx")


def test_operator_path_with_account_id(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id="my_account")
    record = _make_record("2026-06-01", 1)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context(run_id="manual__2026"))

    path = result[0]["path"]
    assert "my_account" in path


def test_operator_path_without_account_id(tmp_path):
    op = _make_operator(base_dir=str(tmp_path), account_id=None)
    record = _make_record("2026-06-01", 1)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    # Path should not contain an account segment (base_dir/safe_run_id/date.ext)
    relative = os.path.relpath(path, str(tmp_path))
    parts = relative.split(os.sep)
    # Expect: safe_run_id / date.json — 2 parts, not 3
    assert len(parts) == 2


def test_csv_fields_match_mapped_record():
    """CALL_FIELDS must match — in order — the keys produced by AvitoHook._map_record."""
    hook = AvitoHook.__new__(AvitoHook)
    raw = {
        "id": 1,
        "buyerPhone": "+7000",
        "sellerPhone": "+7001",
        "virtualPhone": "+7002",
        "createTime": "2026-06-01T09:00:00+03:00",
        "startTime": "2026-06-01T09:01:00+03:00",
        "duration": 30,
        "waitingDuration": 2.5,
        "price": 5000,
        "statusId": 0,
        "itemId": 123,
        "groupTitle": "Group",
        "isArbitrageAvailable": True,
        "recordUrl": "https://example.com/rec.mp3",
    }
    record = hook._map_record(raw, None)
    assert tuple(record.keys()) == CALL_FIELDS
    assert CALL_FIELDS[0] == "account_id"
    assert record["account_id"] is None

    # account_id is passed through verbatim as the first key
    record_with_id = hook._map_record(raw, "acc1")
    assert tuple(record_with_id.keys())[0] == "account_id"
    assert record_with_id["account_id"] == "acc1"


def test_operator_passes_account_id_to_hook(tmp_path):
    """account_id must be forwarded to AvitoHook constructor."""
    op = _make_operator(base_dir=str(tmp_path), account_id="my_acc")
    with patch("airflow_provider_avito.operators.calls.AvitoHook") as MockHook:
        mock_instance = MockHook.return_value
        mock_instance.get_calls.return_value = []
        op.execute(_make_context())
    MockHook.assert_called_once_with(avito_conn_id="avito_test", account_id="my_acc", loki=None)


def test_loki_conn_id_in_template_fields():
    assert "loki_conn_id" in AvitoCallsOperator.template_fields


def test_operator_builds_loki_client_when_conn_id_set(tmp_path):
    """loki_conn_id set → a LokiClient is built with the correlation context and handed to the hook."""
    op = _make_operator(base_dir=str(tmp_path), account_id="my_acc", loki_conn_id="loki_test")
    context = _make_context(run_id="manual__run", ti=_make_ti(try_number=3, map_index=7))

    with patch("airflow_provider_avito.operators.calls.LokiClient") as MockLoki:
        with patch("airflow_provider_avito.operators.calls.AvitoHook") as MockHook:
            MockHook.return_value.get_calls.return_value = []
            op.execute(context)

    MockLoki.assert_called_once_with(
        conn_id="loki_test",
        context={
            # Unattached to a DAG, BaseOperator.dag_id falls back to this.
            "dag_id": f"adhoc_{op.owner}",
            "task_id": "test_task",
            "dag_run_id": "manual__run",
            "try_number": 3,
            "map_index": 7,
        },
    )
    MockHook.assert_called_once_with(
        avito_conn_id="avito_test", account_id="my_acc", loki=MockLoki.return_value
    )


def test_operator_without_loki_conn_id_builds_no_client(tmp_path):
    """Default (no loki_conn_id): no LokiClient, loki=None, and context["ti"] is never read."""
    op = _make_operator(base_dir=str(tmp_path))
    assert op.loki_conn_id is None
    context = _make_context()
    assert "ti" not in context

    with patch("airflow_provider_avito.operators.calls.LokiClient") as MockLoki:
        with patch("airflow_provider_avito.operators.calls.AvitoHook") as MockHook:
            MockHook.return_value.get_calls.return_value = []
            result = op.execute(context)

    assert result == []
    MockLoki.assert_not_called()
    assert MockHook.call_args.kwargs["loki"] is None


def test_operator_drops_records_with_date_none(tmp_path):
    """Records where date is None (no startTime) must be silently skipped."""
    op = _make_operator(base_dir=str(tmp_path))
    records = [
        {"account_id": None,
         "id": 1, "date": None, "buyer_phone": None, "seller_phone": None,
         "virtual_phone": None, "create_time": None, "start_time": None,
         "duration": None, "waiting_duration": None, "price": None,
         "price_rub": None, "status_id": None, "status": None, "item_id": None,
         "group_title": None, "is_arbitrage_available": None, "record_url": None},
        _make_record("2026-06-01", 2),
    ]
    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 1
    assert result[0]["date"] == "2026-06-01"


def test_operator_write_overwrites_existing_file(tmp_path):
    """_write must replace a pre-existing file at the same path."""
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    path = str(tmp_path / "run" / "2026-06-01.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write("stale content\n")

    records = [_make_record("2026-06-01", 99)]
    op._write(records, path)

    with open(path, encoding="utf-8") as f:
        data = json.loads(f.readline())
    assert data["id"] == 99


def test_snapshot_ts_added_to_json_records(tmp_path):
    """add_snapshot_ts=True must inject snapshot_ts into every JSON record."""
    op = _make_operator(base_dir=str(tmp_path), output_format="json", add_snapshot_ts=True)
    records = [_make_record("2026-06-01", 1), _make_record("2026-06-01", 2)]

    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8") as f:
        lines = f.readlines()
    assert len(lines) == 2
    for line in lines:
        parsed = json.loads(line)
        assert parsed["snapshot_ts"] == "2026-06-01T12:00:00"


def test_snapshot_ts_keeps_account_id_first(tmp_path):
    """With add_snapshot_ts=True, snapshot_ts is appended at the end while account_id stays first."""
    op = _make_operator(base_dir=str(tmp_path), output_format="json", add_snapshot_ts=True)
    record = _make_record("2026-06-01", 1, account_id="acc1")

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8") as f:
        parsed = json.loads(f.readline())
    keys = list(parsed.keys())
    assert keys[0] == "account_id"
    assert parsed["account_id"] == "acc1"
    assert keys[-1] == "snapshot_ts"
    assert parsed["snapshot_ts"] == "2026-06-01T12:00:00"


def test_snapshot_ts_in_result(tmp_path):
    """add_snapshot_ts=True must put the literal dag_run.start_date-derived value into result."""
    op = _make_operator(base_dir=str(tmp_path), add_snapshot_ts=True)
    records = [_make_record("2026-06-01", 1), _make_record("2026-06-02", 2)]

    with patch.object(AvitoHook, "get_calls", return_value=records):
        result = op.execute(_make_context())

    assert len(result) == 2
    for entry in result:
        assert entry["snapshot_ts"] == "2026-06-01T12:00:00"


def test_snapshot_ts_not_added_by_default(tmp_path):
    """add_snapshot_ts defaults to False — snapshot_ts must not appear in JSON output."""
    op = _make_operator(base_dir=str(tmp_path), output_format="json")
    record = _make_record("2026-06-01", 1)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8") as f:
        parsed = json.loads(f.readline())
    assert "snapshot_ts" not in parsed
    assert result[0]["snapshot_ts"] is None


def test_snapshot_ts_not_added_to_csv(tmp_path):
    """add_snapshot_ts=True with output_format=csv must not add a snapshot_ts column."""
    op = _make_operator(base_dir=str(tmp_path), output_format="csv", add_snapshot_ts=True)
    record = _make_record("2026-06-01", 1)

    with patch.object(AvitoHook, "get_calls", return_value=[record]):
        result = op.execute(_make_context())

    path = result[0]["path"]
    with open(path, encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        rows = list(reader)
    assert "snapshot_ts" not in reader.fieldnames
    assert len(rows) == 1
    # result still reports snapshot_ts even though CSV doesn't carry the field
    assert result[0]["snapshot_ts"] == "2026-06-01T12:00:00"


def test_snapshot_ts_empty_result(tmp_path):
    """add_snapshot_ts=True with no calls must not raise and must return an empty list."""
    op = _make_operator(base_dir=str(tmp_path), add_snapshot_ts=True)

    with patch.object(AvitoHook, "get_calls", return_value=[]):
        result = op.execute(_make_context())

    assert result == []


def test_snapshot_ts_requires_dag_run_in_context(tmp_path):
    """add_snapshot_ts=True with no dag_run in context must raise KeyError, not silently skip."""
    op = _make_operator(base_dir=str(tmp_path), add_snapshot_ts=True)
    context = {"run_id": "manual__2026-06-01T00:00:00+00:00"}  # no dag_run

    with patch.object(AvitoHook, "get_calls", return_value=[_make_record("2026-06-01", 1)]):
        with pytest.raises(KeyError, match="dag_run"):
            op.execute(context)
