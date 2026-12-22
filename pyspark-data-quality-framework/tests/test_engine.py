"""Engine tests: config validation, gate logic, reference resolution."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_framework import run_checks, validate_config  # noqa: E402
from dq_framework.engine import ConfigError  # noqa: E402

ROWS = [
    {"order_id": "O1", "customer_id": "C1"},
    {"order_id": "O2", "customer_id": "C999"},  # orphan
]


def _config(severity="error"):
    return {
        "dataset": "orders",
        "checks": [
            {
                "id": "pk_not_null", "type": "not_null", "severity": "error",
                "params": {"columns": ["order_id"], "max_null_pct": 0},
            },
            {
                "id": "customer_exists", "type": "referential_integrity",
                "severity": severity,
                "params": {"column": "customer_id", "reference": "customers",
                           "max_orphan_pct": 0},
            },
        ],
    }


def test_gate_fails_on_error_severity_failure():
    report = run_checks(ROWS, _config("error"), reference_data={"customers": ["C1"]})
    assert report.gate_status == "FAIL"
    assert not report.passed
    assert report.summary()["error_failures"] == ["customer_exists"]


def test_gate_warns_but_passes_on_warn_severity_failure():
    report = run_checks(ROWS, _config("warn"), reference_data={"customers": ["C1"]})
    assert report.gate_status == "WARN"
    assert report.passed  # publish, but alert


def test_gate_passes_when_all_checks_pass():
    rows = [{"order_id": "O1", "customer_id": "C1"}]
    report = run_checks(rows, _config(), reference_data={"customers": ["C1"]})
    assert report.gate_status == "PASS"
    assert report.summary()["passed_checks"] == 2


def test_all_results_share_one_run_id():
    report = run_checks(ROWS, _config(), reference_data={"customers": ["C1"]})
    assert {r.run_id for r in report.results} == {report.run_id}
    assert report.run_id  # non-empty


def test_missing_reference_data_is_a_config_error():
    try:
        run_checks(ROWS, _config())
    except ConfigError as exc:
        assert "customers" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ConfigError")


def test_unknown_check_type_rejected():
    config = {"dataset": "x", "checks": [{"id": "a", "type": "magic", "params": {}}]}
    try:
        validate_config(config)
    except ConfigError as exc:
        assert "magic" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ConfigError")


def test_duplicate_check_ids_rejected():
    check = {"id": "a", "type": "row_count", "params": {"min_rows": 1}}
    try:
        validate_config({"dataset": "x", "checks": [check, dict(check)]})
    except ConfigError as exc:
        assert "Duplicate" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ConfigError")


def test_bad_severity_and_bad_params_rejected():
    try:
        validate_config({
            "dataset": "x",
            "checks": [{"id": "a", "type": "row_count", "severity": "fatal",
                        "params": {}}],
        })
    except ValueError as exc:
        assert "fatal" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ValueError for bad severity")

    try:
        run_checks(ROWS, {
            "dataset": "x",
            "checks": [{"id": "a", "type": "not_null",
                        "params": {"colunms": ["order_id"]}}],  # typo
        })
    except ConfigError as exc:
        assert "invalid params" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ConfigError for typo'd param")


def test_example_config_is_valid_and_demo_data_warns():
    """End-to-end: the shipped example config + synthetic data = WARN gate."""
    from dq_framework import load_config
    from dq_framework.cli import read_csv_rows

    root = Path(__file__).resolve().parents[1]
    config = load_config(root / "config" / "checks.example.yaml")
    orders = read_csv_rows(root / "data" / "sample_orders.csv")
    customers = read_csv_rows(root / "data" / "sample_customers.csv")
    report = run_checks(
        orders, config,
        reference_data={"customers": [c["customer_id"] for c in customers]},
    )
    assert report.gate_status == "WARN"  # one orphan customer, by design
    assert report.summary()["warning_failures"] == ["orders_customer_exists"]
    assert report.summary()["total_checks"] == 9
