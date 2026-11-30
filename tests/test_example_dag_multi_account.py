"""Smoke tests: multi-account example DAG imports without errors."""

from __future__ import annotations

import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from airflow.models import BaseOperator

from airflow_provider_avito.hooks.avito import Account

_MOD_NAME = "examples.bq_and_s3_multi_account_dag"
# The DAG module calls get_accounts at import time (module-level code inside the @dag body runs
# when the trailing `avito_to_bq_and_s3_multi_account()` call executes the decorated function).
# Patching the source function ensures the mock is bound before import.
_PATCH_TARGET = "airflow_provider_avito.hooks.avito.get_accounts"

# Provider sub-packages not installed in the test environment.
# NOTE: do NOT include "airflow.providers" — it is a real namespace package.
_MISSING_PROVIDERS = [
    "airflow.providers.amazon",
    "airflow.providers.amazon.aws",
    "airflow.providers.amazon.aws.transfers",
    "airflow.providers.amazon.aws.transfers.local_to_s3",
    "airflow.providers.google",
    "airflow.providers.google.cloud",
    "airflow.providers.google.cloud.hooks",
    "airflow.providers.google.cloud.hooks.gcs",
    "airflow.providers.google.cloud.transfers",
    "airflow.providers.google.cloud.transfers.gcs_to_bigquery",
    "airflow.providers.google.cloud.transfers.local_to_gcs",
]


class _StubTransferOperator(BaseOperator):
    """Stand-in for the GCS / BigQuery / S3 operators that creates real tasks.

    ``partial()`` and ``expand_kwargs()`` accept only arguments named in ``__init__``,
    hence the explicit list.
    """

    def __init__(
        self,
        *,
        gcp_conn_id=None,
        aws_conn_id=None,
        bucket=None,
        dest_bucket=None,
        replace=None,
        src=None,
        dst=None,
        filename=None,
        dest_key=None,
        source_objects=None,
        destination_project_dataset_table=None,
        schema_fields=None,
        source_format=None,
        write_disposition=None,
        create_disposition=None,
        time_partitioning=None,
        **kwargs,
    ):
        super().__init__(**kwargs)

    def execute(self, context):
        raise NotImplementedError


def _make_provider_stubs() -> dict[str, types.ModuleType]:
    """Build a dict of stub modules to inject into sys.modules."""
    stubs: dict[str, types.ModuleType] = {}

    for name in _MISSING_PROVIDERS:
        if name in sys.modules:
            continue
        mod = types.ModuleType(name)
        stubs[name] = mod

    def _get(name: str) -> types.ModuleType:
        return stubs.get(name, sys.modules.get(name, types.ModuleType(name)))

    gcs_mod = _get("airflow.providers.google.cloud.hooks.gcs")
    gcs_mod.GCSHook = MagicMock(name="GCSHook")

    gcs_to_bq_mod = _get("airflow.providers.google.cloud.transfers.gcs_to_bigquery")
    gcs_to_bq_mod.GCSToBigQueryOperator = _StubTransferOperator

    local_to_gcs_mod = _get("airflow.providers.google.cloud.transfers.local_to_gcs")
    local_to_gcs_mod.LocalFilesystemToGCSOperator = _StubTransferOperator

    s3_mod = _get("airflow.providers.amazon.aws.transfers.local_to_s3")
    s3_mod.LocalFilesystemToS3Operator = _StubTransferOperator

    return stubs


def _import_dag_module(mock_accounts: list[Account]):
    """Import (or re-import) the multi-account DAG module with mocked providers
    and a mocked get_accounts function.

    Removes the cached module so that module-level code re-runs each time.
    """
    sys.modules.pop(_MOD_NAME, None)

    stubs = _make_provider_stubs()
    previously_absent = [k for k in stubs if k not in sys.modules]
    sys.modules.update(stubs)

    try:
        with patch(_PATCH_TARGET, return_value=mock_accounts):
            mod = importlib.import_module(_MOD_NAME)
    finally:
        for k in previously_absent:
            sys.modules.pop(k, None)

    return mod


def _get_dag_obj(mod):
    """Return the actual DAG object from a @dag-decorated callable."""
    decorated = mod.avito_to_bq_and_s3_multi_account
    if hasattr(decorated, "dag"):
        return decorated.dag
    return decorated()


class TestMultiAccountDagImport:
    """Smoke tests: DAG imports without errors."""

    def test_dag_imports_with_empty_accounts(self):
        """DAG imports successfully when get_accounts returns []."""
        mod = _import_dag_module([])
        assert hasattr(mod, "avito_to_bq_and_s3_multi_account")

    def test_dag_imports_with_two_accounts(self):
        """DAG imports successfully when get_accounts returns two accounts."""
        accounts = [Account(id="aa"), Account(id="bb")]
        mod = _import_dag_module(accounts)
        assert hasattr(mod, "avito_to_bq_and_s3_multi_account")

    def test_dag_imports_does_not_raise_on_empty_connection(self):
        """DAG import must not raise when get_accounts returns [] (empty/missing connection)."""
        mod = _import_dag_module([])
        assert mod.avito_to_bq_and_s3_multi_account is not None

    def test_bq_schema_has_18_fields(self):
        """BQ_SCHEMA must contain exactly 18 fields with account_id first."""
        mod = _import_dag_module([])
        assert len(mod.BQ_SCHEMA) == 18
        assert mod.BQ_SCHEMA[0] == {"name": "account_id", "type": "STRING", "mode": "NULLABLE"}


class TestMultiAccountDagTaskGroups:
    """Verify that TaskGroups are created for each account."""

    def test_no_task_groups_when_accounts_empty(self):
        """When accounts is [], the DAG body has no cabinet_* TaskGroups."""
        mod = _import_dag_module([])
        dag_obj = _get_dag_obj(mod)
        task_group_ids = set(dag_obj.task_group_dict.keys())
        cabinet_groups = [tgid for tgid in task_group_ids if tgid.startswith("cabinet_")]
        assert cabinet_groups == []

    def test_two_task_groups_for_two_accounts(self):
        """When two accounts are present, two TaskGroups are created."""
        accounts = [Account(id="aa"), Account(id="bb")]
        mod = _import_dag_module(accounts)
        dag_obj = _get_dag_obj(mod)

        task_group_ids = set(dag_obj.task_group_dict.keys())
        assert "cabinet_aa" in task_group_ids
        assert "cabinet_bb" in task_group_ids

    def test_task_group_ids_match_sanitized_account_ids(self):
        """TaskGroup ids use sanitized account ids."""
        accounts = [Account(id="a.b"), Account(id="c/d")]
        mod = _import_dag_module(accounts)
        dag_obj = _get_dag_obj(mod)

        task_group_ids = set(dag_obj.task_group_dict.keys())
        assert "cabinet_a_b" in task_group_ids
        assert "cabinet_c_d" in task_group_ids


def _get_cleanup_task():
    """Return the cabinet_aa.cleanup task of the example DAG."""
    mod = _import_dag_module([Account(id="aa")])
    return _get_dag_obj(mod).task_dict["cabinet_aa.cleanup"]


def _get_cleanup_callable():
    """Return the raw python function behind the cabinet_aa.cleanup task."""
    return _get_cleanup_task().python_callable


def _make_run_files(run_dir) -> list[dict]:
    """Create one file per date in run_dir and return collect-like XCom results."""
    run_dir.mkdir(parents=True)
    results = []
    for d in ("2026-01-01", "2026-01-02"):
        path = run_dir / f"{d}.json"
        path.write_text("{}")
        results.append({"date": d, "path": str(path)})
    return results


class TestMultiAccountDagCleanup:
    """cleanup removes exactly the folders referenced by the paths from XCom."""

    def test_cleanup_removes_dir_taken_from_path(self, tmp_path):
        """The folder holding the returned paths is removed."""
        run_dir = tmp_path / "dag_a" / "aa" / "run"
        results = _make_run_files(run_dir)

        _get_cleanup_callable()(results)

        assert not run_dir.exists()

    def test_cleanup_keeps_other_run_dirs(self, tmp_path):
        """Folders not referenced by the results stay intact."""
        first = tmp_path / "dag_a" / "aa" / "run"
        second = tmp_path / "dag_b" / "aa" / "run"
        first_results = _make_run_files(first)
        second_results = _make_run_files(second)

        _get_cleanup_callable()(first_results)

        assert not first.exists()
        assert second.is_dir()
        assert all(Path(r["path"]).is_file() for r in second_results)

    def test_cleanup_removes_every_dir_in_results(self, tmp_path):
        """Results spanning several folders remove each of them."""
        first = tmp_path / "dag_a" / "aa" / "first"
        second = tmp_path / "dag_a" / "aa" / "second"
        results = _make_run_files(first) + _make_run_files(second)

        _get_cleanup_callable()(results)

        assert not first.exists()
        assert not second.exists()

    @pytest.mark.parametrize("results", [None, []])
    def test_cleanup_without_results_does_nothing(self, results):
        """A failed or empty collect leaves nothing to remove."""
        cleanup = _get_cleanup_callable()

        with patch("shutil.rmtree") as rmtree:
            cleanup(results)

        rmtree.assert_not_called()

    def test_cleanup_ignores_missing_dir(self, tmp_path):
        """A folder that no longer exists is skipped without an error."""
        sibling = tmp_path / "dag_a" / "aa" / "other_run"
        _make_run_files(sibling)
        missing = tmp_path / "dag_a" / "aa" / "run" / "2026-01-01.json"

        _get_cleanup_callable()([{"date": "2026-01-01", "path": str(missing)}])

        assert sibling.is_dir()

    def test_cleanup_runs_after_loads_and_also_after_failures(self):
        """Running earlier would delete files while the uploads are still reading them."""
        cleanup = _get_cleanup_task()

        assert cleanup.trigger_rule == "all_done"
        # upload_gcs must be direct: load_bq turns upstream_failed while other uploads still run.
        assert {
            "cabinet_aa.upload_gcs",
            "cabinet_aa.load_bq",
            "cabinet_aa.upload_s3",
        } <= cleanup.upstream_task_ids
