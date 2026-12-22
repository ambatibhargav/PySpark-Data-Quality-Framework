"""Reporting: human-readable output and audit-table-ready rows.

Two audiences, two formats:
- Engineers on call want a short console summary they can scan in seconds.
- Governance/audit want one flat row per check in a table they can query
  for trends ("null rate on customer_id has crept up for 6 days").
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .models import DQReport


def format_console(report: DQReport) -> str:
    lines = [
        f"Data quality report: dataset={report.dataset} run_id={report.run_id}",
        f"Gate: {report.gate_status}  "
        f"({report.summary()['passed_checks']}/{len(report.results)} checks passed)",
        "-" * 78,
    ]
    for r in report.results:
        mark = "PASS" if r.passed else "FAIL"
        lines.append(
            f"[{mark}] ({r.severity.value:5}) {r.check_id:<34} "
            f"{r.metric_name}={r.metric_value} threshold={r.threshold}"
        )
        if not r.passed:
            lines.append(f"       -> {r.message}")
    return "\n".join(lines)


def to_audit_rows(report: DQReport) -> list[dict[str, Any]]:
    """Flatten results into rows matching ``sql/dq_results_ddl.sql``.

    ``details`` is JSON-encoded into a single string column: the audit table
    stays stable as checks evolve, while the evidence remains queryable
    (``details:orphan_examples`` in Databricks/Spark SQL, ``->>`` in Postgres).
    """
    rows = []
    for r in report.results:
        row = r.to_dict()
        row["details"] = json.dumps(row["details"], default=str, sort_keys=True)
        row["run_date"] = r.checked_at[:10]  # partition column
        rows.append(row)
    return rows


def write_json_report(report: DQReport, path: str | Path) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report.to_dict(), indent=2, default=str), encoding="utf-8")
    return path
