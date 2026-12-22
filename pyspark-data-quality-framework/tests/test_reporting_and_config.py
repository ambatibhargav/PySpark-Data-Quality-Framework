"""Reporting + config-loader tests (audit rows, JSON, YAML/JSON loading)."""

import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_framework import (  # noqa: E402
    format_console,
    load_config,
    run_checks,
    to_audit_rows,
    write_json_report,
)
from dq_framework.engine import ConfigError  # noqa: E402

CONFIG = {
    "dataset": "orders",
    "checks": [
        {"id": "rc", "type": "row_count", "severity": "error",
         "params": {"min_rows": 1}},
    ],
}


def _report():
    return run_checks([{"order_id": "O1"}], CONFIG, run_id="test-run-1")


def test_audit_rows_match_ddl_shape():
    rows = to_audit_rows(_report())
    assert len(rows) == 1
    row = rows[0]
    # Columns promised by sql/dq_results_ddl.sql
    for column in (
        "run_id", "run_date", "dataset", "check_id", "check_type", "severity",
        "passed", "metric_name", "metric_value", "threshold", "message",
        "details", "checked_at",
    ):
        assert column in row, f"missing audit column {column}"
    assert row["run_id"] == "test-run-1"
    assert row["severity"] == "error"
    json.loads(row["details"])  # details must be valid JSON text


def test_console_and_json_report():
    report = _report()
    text = format_console(report)
    assert "Gate: PASS" in text and "rc" in text
    with tempfile.TemporaryDirectory() as tmp:
        path = write_json_report(report, Path(tmp) / "report.json")
        payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["summary"]["gate_status"] == "PASS"
    assert payload["results"][0]["check_id"] == "rc"


def test_load_json_config_without_yaml_dependency():
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "checks.json"
        path.write_text(json.dumps(CONFIG), encoding="utf-8")
        assert load_config(path)["dataset"] == "orders"


def test_load_missing_or_bad_config_raises():
    try:
        load_config("/nonexistent/checks.yaml")
    except ConfigError:
        pass
    else:  # pragma: no cover
        raise AssertionError("expected ConfigError for missing file")

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "checks.yaml"
        path.write_text("dataset: [unclosed\n", encoding="utf-8")
        try:
            load_config(path)
        except ConfigError:
            pass
        else:  # pragma: no cover
            raise AssertionError("expected ConfigError for invalid YAML")


def test_spark_adapter_imports_without_pyspark():
    """Importing the adapter must not require Spark; only calling it does."""
    from dq_framework import spark_adapter

    assert "not_null" in spark_adapter._SPARK_CHECKS
    assert spark_adapter._spark_type_matches("decimal(18,2)", "float")
    assert not spark_adapter._spark_type_matches("string", "integer")
