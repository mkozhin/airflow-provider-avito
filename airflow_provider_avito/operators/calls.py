from __future__ import annotations

import csv
import json
import os
import re
from collections import defaultdict
from typing import TypedDict

from airflow.models import BaseOperator

from airflow_provider_avito.hooks.avito import AvitoHook, CALL_FIELDS
from airflow_provider_avito.hooks.loki import LokiClient

_OUTPUT_FORMATS = ("json", "csv")

# Dots are kept so that DAGs "a.b" and "a_b" stay apart; the substitution only
# matters for the "adhoc_<owner>" fallback of an operator without a DAG.
_DAG_ID_SANITIZE_RE = re.compile(r"[^\w.-]")
_RUN_ID_SANITIZE_RE = re.compile(r"[^\w-]")
# The date comes from the API and names the file.
_DATE_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")


class CallRecord(TypedDict):
    date: str
    path: str
    snapshot_ts: str | None


_CSV_FIELDS = list(CALL_FIELDS)


class AvitoCallsOperator(BaseOperator):
    template_fields = ("date_from", "date_to", "avito_conn_id", "loki_conn_id")
    ui_color = "#e8f4fd"

    def __init__(
        self,
        *,
        avito_conn_id: str = "avito_default",
        date_from: str,
        date_to: str,
        base_dir: str = "/tmp/avito",
        output_format: str = "json",
        account_id: str | None = None,
        add_snapshot_ts: bool = False,
        loki_conn_id: str | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        if output_format not in _OUTPUT_FORMATS:
            raise ValueError(f"output_format must be one of {_OUTPUT_FORMATS}, got {output_format!r}")
        self.avito_conn_id = avito_conn_id
        self.date_from = date_from
        self.date_to = date_to
        self.base_dir = base_dir
        self.output_format = output_format
        self.account_id = account_id
        self.add_snapshot_ts = add_snapshot_ts
        self.loki_conn_id = loki_conn_id

    def _validate_dag_id(self) -> None:
        """Raise ``ValueError`` for ``.``, ``..`` and a ``dag_id`` with a newline.

        Airflow accepts a trailing newline, which would be sanitised to ``_`` and
        land in the folder of another DAG.
        """
        if self.dag_id in (".", "..") or "\n" in self.dag_id:
            raise ValueError(f"dag_id {self.dag_id!r} cannot be used as a directory name")

    def _safe_dag_id(self) -> str:
        """Return ``dag_id`` as a directory name; ``ValueError`` if it is rejected."""
        self._validate_dag_id()
        return _DAG_ID_SANITIZE_RE.sub("_", self.dag_id)

    def _build_path(self, run_id: str, date: str, account_id: str | None = None) -> str:
        """Return ``{base_dir}/{dag_id}/[{account_id}/]{run_id}/{date}.{ext}``.

        ``run_id`` is unique only within one DAG, so ``dag_id`` keeps DAGs that
        share ``base_dir`` and a schedule out of each other's folders.

        A ``date`` other than ``YYYY-MM-DD`` raises ``ValueError``: path
        separators in it would take the file out of the run folder.
        """
        if not _DATE_RE.fullmatch(date):
            raise ValueError(f"date {date!r} is not YYYY-MM-DD")
        safe_run_id = _RUN_ID_SANITIZE_RE.sub("_", run_id)
        ext = "json" if self.output_format == "json" else "csv"
        dag_dir = os.path.join(self.base_dir, self._safe_dag_id())
        if account_id is not None:
            return os.path.join(dag_dir, account_id, safe_run_id, f"{date}.{ext}")
        return os.path.join(dag_dir, safe_run_id, f"{date}.{ext}")

    def _write(self, records: list[dict], path: str) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if self.output_format == "json":
            with open(path, "w", encoding="utf-8") as f:
                for row in records:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
        else:
            with open(path, "w", encoding="utf-8", newline="") as f:
                writer = csv.DictWriter(f, fieldnames=_CSV_FIELDS, quoting=csv.QUOTE_ALL)
                writer.writeheader()
                writer.writerows(records)

    def _build_loki_client(self, context) -> LokiClient | None:
        """Return the diagnostics sink for this run, or ``None`` when it is off.

        Diagnostics are opt-in, and an unset ``loki_conn_id`` — including a
        template that renders empty — leaves them off: nothing is constructed
        and the task context is not read beyond what the export itself needs.
        """
        if not self.loki_conn_id:
            return None
        ti = context["ti"]
        return LokiClient(
            conn_id=self.loki_conn_id,
            context={
                "dag_id": self.dag_id,
                "task_id": self.task_id,
                "dag_run_id": context["run_id"],
                "try_number": ti.try_number,
                "map_index": ti.map_index,
            },
        )

    def execute(self, context) -> list[CallRecord]:
        # Fail before the slow, rate-limited fetch, and even when it finds no calls.
        self._validate_dag_id()

        hook = AvitoHook(
            avito_conn_id=self.avito_conn_id,
            account_id=self.account_id,
            loki=self._build_loki_client(context),
        )
        calls = hook.get_calls(self.date_from, self.date_to)

        snapshot_ts = (
            context["dag_run"].start_date.strftime("%Y-%m-%dT%H:%M:%S") if self.add_snapshot_ts else None
        )

        by_date: dict[str, list[dict]] = defaultdict(list)
        for record in calls:
            date = record.get("date")
            if date:
                by_date[date].append(record)

        run_id = context["run_id"]
        result: list[CallRecord] = []

        # All paths are built first, so that a bad date fails the task before any file is written.
        paths = {date: self._build_path(run_id, date, self.account_id) for date in by_date}

        for date, records in sorted(by_date.items()):
            path = paths[date]
            if snapshot_ts and self.output_format == "json":
                records = [{**row, "snapshot_ts": snapshot_ts} for row in records]
            self._write(records, path)
            result.append(CallRecord(date=date, path=path, snapshot_ts=snapshot_ts))

        return result
