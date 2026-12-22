"""Core data models for the data-quality framework.

Design note (for learning): everything in this module is plain Python with
no Spark, Airflow or cloud imports. That is deliberate. The *rules* of data
quality ("what counts as a failure?") should be testable in milliseconds on
a laptop, while the *engine* that scans billions of rows (PySpark on
Databricks) is a separate, replaceable adapter. See ``spark_adapter.py``.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any


class Severity(str, Enum):
    """How much a failed check should hurt.

    - ``ERROR``: fail the pipeline gate (do not publish downstream).
    - ``WARN``:  publish, but surface the problem loudly.
    - ``INFO``:  record only; useful for profiling / trend watching.
    """

    ERROR = "error"
    WARN = "warn"
    INFO = "info"

    @classmethod
    def parse(cls, value: str | "Severity") -> "Severity":
        if isinstance(value, cls):
            return value
        try:
            return cls(str(value).strip().lower())
        except ValueError as exc:
            allowed = ", ".join(s.value for s in cls)
            raise ValueError(f"Unknown severity {value!r}. Allowed: {allowed}") from exc


def new_run_id() -> str:
    """A short, unique id tying together every result from one pipeline run."""
    return uuid.uuid4().hex[:16]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class CheckResult:
    """The outcome of a single check against a single dataset.

    One row of this shape is written per check to the audit table
    (see ``sql/dq_results_ddl.sql``), so the fields here deliberately mirror
    that table's columns.
    """

    check_id: str
    check_type: str
    dataset: str
    passed: bool
    severity: Severity
    metric_name: str
    metric_value: float
    threshold: float
    message: str
    run_id: str = ""
    checked_at: str = field(default_factory=utc_now_iso)
    details: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        data["severity"] = self.severity.value
        return data


@dataclass
class DQReport:
    """All check results for one dataset in one run, plus the gate decision."""

    dataset: str
    run_id: str
    results: list[CheckResult]

    @property
    def failed(self) -> list[CheckResult]:
        return [r for r in self.results if not r.passed]

    @property
    def error_failures(self) -> list[CheckResult]:
        return [r for r in self.failed if r.severity is Severity.ERROR]

    @property
    def warning_failures(self) -> list[CheckResult]:
        return [r for r in self.failed if r.severity is Severity.WARN]

    @property
    def gate_status(self) -> str:
        """``FAIL`` blocks publishing; ``WARN`` publishes with a warning."""
        if self.error_failures:
            return "FAIL"
        if self.warning_failures:
            return "WARN"
        return "PASS"

    @property
    def passed(self) -> bool:
        """True unless an ERROR-severity check failed."""
        return self.gate_status != "FAIL"

    def summary(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "run_id": self.run_id,
            "gate_status": self.gate_status,
            "total_checks": len(self.results),
            "passed_checks": len(self.results) - len(self.failed),
            "failed_checks": len(self.failed),
            "error_failures": [r.check_id for r in self.error_failures],
            "warning_failures": [r.check_id for r in self.warning_failures],
        }

    def to_dict(self) -> dict[str, Any]:
        return {
            "summary": self.summary(),
            "results": [r.to_dict() for r in self.results],
        }
