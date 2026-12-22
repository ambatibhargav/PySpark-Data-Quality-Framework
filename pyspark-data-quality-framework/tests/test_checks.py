"""Unit tests for the pure-Python checks.

These run in milliseconds with no Spark, no files and no network - that is
the whole point of separating check logic from the Spark adapter.
Written as plain assert-based functions so they run under pytest in CI and
can also be executed directly where pytest is unavailable.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from dq_framework import checks  # noqa: E402
from dq_framework.models import Severity  # noqa: E402

ERR = Severity.ERROR
WARN = Severity.WARN

ORDERS = [
    {"order_id": "O1", "customer_id": "C1", "amount": 10.0, "status": "completed"},
    {"order_id": "O2", "customer_id": "C2", "amount": 20.0, "status": "pending"},
    {"order_id": "O3", "customer_id": "C1", "amount": 30.0, "status": "completed"},
]


def _kw(**overrides):
    base = {"check_id": "t", "dataset": "orders", "severity": ERR}
    base.update(overrides)
    return base


# --- not_null ---------------------------------------------------------------

def test_not_null_passes_on_clean_data():
    result = checks.check_not_null(ORDERS, columns=["order_id"], **_kw())
    assert result.passed and result.metric_value == 0.0


def test_not_null_counts_none_and_empty_string():
    rows = [{"a": None}, {"a": ""}, {"a": "  "}, {"a": "x"}]
    result = checks.check_not_null(rows, columns=["a"], max_null_pct=50, **_kw())
    assert not result.passed
    assert result.metric_value == 75.0


def test_not_null_respects_threshold():
    rows = [{"a": None}] + [{"a": i} for i in range(99)]
    assert checks.check_not_null(rows, columns=["a"], max_null_pct=1, **_kw()).passed
    assert not checks.check_not_null(rows, columns=["a"], max_null_pct=0.5, **_kw()).passed


# --- duplicates -------------------------------------------------------------

def test_no_duplicates_passes_and_fails():
    assert checks.check_no_duplicates(ORDERS, key_columns=["order_id"], **_kw()).passed
    dup = ORDERS + [dict(ORDERS[0])]
    result = checks.check_no_duplicates(dup, key_columns=["order_id"], **_kw())
    assert not result.passed
    assert result.metric_value == 25.0  # 1 extra copy in 4 rows


def test_no_duplicates_composite_key():
    rows = [{"a": 1, "b": 1}, {"a": 1, "b": 2}, {"a": 1, "b": 1}]
    result = checks.check_no_duplicates(rows, key_columns=["a", "b"], **_kw())
    assert not result.passed and result.details["duplicate_key_examples"] == [[1, 1]]


# --- schema -----------------------------------------------------------------

def test_schema_passes_with_expected_columns_and_types():
    result = checks.check_schema(
        ORDERS,
        expected_columns={"order_id": "string", "amount": "float"},
        **_kw(),
    )
    assert result.passed


def test_schema_fails_on_missing_column():
    result = checks.check_schema(ORDERS, expected_columns={"cust_id": "string"}, **_kw())
    assert not result.passed
    assert result.details["missing_columns"] == ["cust_id"]


def test_schema_fails_on_wrong_type_and_bool_is_not_integer():
    rows = [{"qty": "three"}, {"qty": True}, {"qty": 3}]
    result = checks.check_schema(rows, expected_columns={"qty": "integer"}, **_kw())
    assert not result.passed
    assert result.details["type_error_counts"] == {"qty": 2}


def test_schema_extra_columns_configurable():
    strict = checks.check_schema(
        ORDERS, expected_columns={"order_id": "string"},
        allow_extra_columns=False, **_kw(),
    )
    assert not strict.passed and "customer_id" in strict.details["extra_columns"]


def test_schema_accepts_iso_date_strings():
    rows = [{"d": "2026-12-17"}, {"d": "not-a-date"}]
    result = checks.check_schema(rows, expected_columns={"d": "date"}, **_kw())
    assert not result.passed and result.details["type_error_counts"] == {"d": 1}


# --- referential integrity ----------------------------------------------------

def test_referential_integrity_finds_orphans():
    result = checks.check_referential_integrity(
        ORDERS, column="customer_id", reference_values=["C1"], **_kw()
    )
    assert not result.passed
    assert result.details["orphan_examples"] == ["C2"]


def test_referential_integrity_ignores_nulls():
    rows = [{"customer_id": None}, {"customer_id": "C1"}]
    result = checks.check_referential_integrity(
        rows, column="customer_id", reference_values=["C1"], **_kw()
    )
    assert result.passed


# --- freshness ----------------------------------------------------------------

def test_freshness_within_and_beyond_window():
    rows = [{"ts": "2026-12-17T10:00:00+00:00"}]
    fresh = checks.check_freshness(
        rows, timestamp_column="ts", max_age_hours=24,
        reference_time="2026-12-18T09:00:00+00:00", **_kw(),
    )
    assert fresh.passed and fresh.metric_value == 23.0
    stale = checks.check_freshness(
        rows, timestamp_column="ts", max_age_hours=12,
        reference_time="2026-12-18T09:00:00+00:00", **_kw(),
    )
    assert not stale.passed


def test_freshness_fails_when_no_parseable_timestamps():
    result = checks.check_freshness(
        [{"ts": "garbage"}], timestamp_column="ts", max_age_hours=24, **_kw()
    )
    assert not result.passed


# --- reconciliation -----------------------------------------------------------

def test_reconciliation_exact_and_within_tolerance():
    exact = checks.check_reconciliation(
        ORDERS, expected_row_count=3, sum_column="amount", expected_sum=60.0, **_kw()
    )
    assert exact.passed
    close = checks.check_reconciliation(
        ORDERS, sum_column="amount", expected_sum=60.3, tolerance_pct=1, **_kw()
    )
    assert close.passed


def test_reconciliation_fails_beyond_tolerance():
    result = checks.check_reconciliation(
        ORDERS, expected_row_count=300, tolerance_pct=1, **_kw()
    )
    assert not result.passed


# --- value range / allowed values / row count ---------------------------------

def test_value_range_flags_negatives_and_non_numeric():
    rows = [{"amount": -5}, {"amount": 10}, {"amount": "oops"}, {"amount": None}]
    result = checks.check_value_range(rows, column="amount", min_value=0, **_kw())
    assert not result.passed
    assert result.metric_value == round(100 * 2 / 3, 4)


def test_allowed_values_flags_unknown_status():
    result = checks.check_allowed_values(
        ORDERS, column="status", allowed_values=["completed"], **_kw()
    )
    assert not result.passed
    assert result.details["invalid_examples"] == ["pending"]


def test_row_count_bounds():
    assert checks.check_row_count(ORDERS, min_rows=1, max_rows=10, **_kw()).passed
    assert not checks.check_row_count([], min_rows=1, **_kw()).passed
    assert not checks.check_row_count(ORDERS, min_rows=1, max_rows=2, **_kw()).passed


def test_missing_column_raises_clear_error():
    try:
        checks.check_not_null(ORDERS, columns=["nope"], **_kw())
    except ValueError as exc:
        assert "nope" in str(exc)
    else:  # pragma: no cover
        raise AssertionError("expected ValueError for unknown column")
