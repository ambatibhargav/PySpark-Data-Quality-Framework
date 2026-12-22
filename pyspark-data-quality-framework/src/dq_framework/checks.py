"""Pure-Python data-quality checks.

Every check takes ``rows`` (a list of dicts) plus its parameters and returns
a :class:`~dq_framework.models.CheckResult`. No Spark, no I/O, no globals:
the same functions run in unit tests, in the sample pipeline, and (via the
adapter) as the reference implementation for the Spark versions.

Conventions
-----------
- ``None`` and empty/whitespace strings both count as null. CSV extracts and
  JSON feeds routinely produce ``""`` where a database would produce NULL,
  and treating them differently hides real defects.
- Percentage metrics are 0-100 (not 0-1), because thresholds in config read
  naturally that way: ``max_null_pct: 0.5`` means "at most 0.5% nulls".
- A check *passes* when its metric is at or under its threshold, unless the
  check documents otherwise (freshness, row count, reconciliation).
"""

from __future__ import annotations

from collections import Counter
from datetime import date, datetime, timezone
from typing import Any, Iterable, Mapping, Sequence

from .models import CheckResult, Severity

Row = Mapping[str, Any]
Rows = Sequence[Row]


# ---------------------------------------------------------------------------
# Small shared helpers
# ---------------------------------------------------------------------------

def is_null(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def _pct(part: int, whole: int) -> float:
    """Percentage, defined as 0.0 for an empty dataset (row_count catches that)."""
    return round(100.0 * part / whole, 4) if whole else 0.0


def _result(
    *,
    check_id: str,
    check_type: str,
    dataset: str,
    passed: bool,
    severity: Severity,
    metric_name: str,
    metric_value: float,
    threshold: float,
    message: str,
    details: dict[str, Any] | None = None,
) -> CheckResult:
    return CheckResult(
        check_id=check_id,
        check_type=check_type,
        dataset=dataset,
        passed=passed,
        severity=severity,
        metric_name=metric_name,
        metric_value=metric_value,
        threshold=threshold,
        message=message,
        details=details or {},
    )


def _require_columns(rows: Rows, columns: Iterable[str]) -> None:
    """Fail fast with a clear error if config names a column that is absent.

    Only checked when there is at least one row: an empty extract is a
    row-count problem, not a config typo, and conflating the two makes
    on-call debugging miserable.
    """
    if not rows:
        return
    present = set(rows[0].keys())
    missing = [c for c in columns if c not in present]
    if missing:
        raise ValueError(
            f"Column(s) {missing} not present in dataset. Available: {sorted(present)}"
        )


# ---------------------------------------------------------------------------
# 1. Nulls / completeness
# ---------------------------------------------------------------------------

def check_not_null(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    columns: Sequence[str],
    max_null_pct: float = 0.0,
) -> CheckResult:
    """Fail if any listed column has more than ``max_null_pct`` % nulls."""
    _require_columns(rows, columns)
    per_column = {
        col: _pct(sum(1 for r in rows if is_null(r.get(col))), len(rows))
        for col in columns
    }
    worst_col, worst_pct = max(per_column.items(), key=lambda kv: kv[1], default=("", 0.0))
    passed = worst_pct <= max_null_pct
    return _result(
        check_id=check_id, check_type="not_null", dataset=dataset, passed=passed,
        severity=severity, metric_name="max_null_pct", metric_value=worst_pct,
        threshold=max_null_pct,
        message=(
            f"Worst column '{worst_col}' has {worst_pct}% nulls "
            f"(allowed {max_null_pct}%)."
        ),
        details={"null_pct_by_column": per_column, "row_count": len(rows)},
    )


# ---------------------------------------------------------------------------
# 2. Duplicates / uniqueness
# ---------------------------------------------------------------------------

def check_no_duplicates(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    key_columns: Sequence[str],
    max_duplicate_pct: float = 0.0,
) -> CheckResult:
    """Fail if the business key repeats more than the threshold allows.

    Metric = % of rows that are *extra copies* beyond the first occurrence,
    so 1 duplicated key in 100 rows (2 rows sharing a key) scores 1%.
    """
    _require_columns(rows, key_columns)
    keys = [tuple(r.get(c) for c in key_columns) for r in rows]
    counts = Counter(keys)
    extra_rows = sum(n - 1 for n in counts.values() if n > 1)
    dup_pct = _pct(extra_rows, len(rows))
    examples = [list(k) for k, n in counts.most_common(5) if n > 1]
    return _result(
        check_id=check_id, check_type="no_duplicates", dataset=dataset,
        passed=dup_pct <= max_duplicate_pct, severity=severity,
        metric_name="duplicate_pct", metric_value=dup_pct,
        threshold=max_duplicate_pct,
        message=(
            f"{extra_rows} duplicate row(s) on key {list(key_columns)} "
            f"({dup_pct}%, allowed {max_duplicate_pct}%)."
        ),
        details={"duplicate_key_examples": examples, "row_count": len(rows)},
    )


# ---------------------------------------------------------------------------
# 3. Schema (columns + types)
# ---------------------------------------------------------------------------

# Config-friendly type names -> Python types. ``bool`` is checked before
# ``int`` because in Python bool is a subclass of int (True == 1).
_TYPE_MAP: dict[str, tuple[type, ...]] = {
    "string": (str,),
    "integer": (int,),
    "float": (int, float),   # an int is a perfectly good float value
    "boolean": (bool,),
    "date": (date, datetime),
    "timestamp": (datetime,),
}


def _type_matches(value: Any, type_name: str) -> bool:
    if type_name == "integer" and isinstance(value, bool):
        return False
    if type_name == "float" and isinstance(value, bool):
        return False
    # Dates often arrive as ISO strings from CSV/JSON; accept those for
    # date/timestamp columns if they actually parse.
    if type_name in ("date", "timestamp") and isinstance(value, str):
        return _parse_datetime(value) is not None
    expected = _TYPE_MAP.get(type_name)
    if expected is None:
        raise ValueError(
            f"Unknown schema type {type_name!r}. Allowed: {sorted(_TYPE_MAP)}"
        )
    return isinstance(value, expected)


def check_schema(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    expected_columns: Mapping[str, str],
    allow_extra_columns: bool = True,
    max_type_error_pct: float = 0.0,
) -> CheckResult:
    """Fail on missing columns, unexpected columns, or wrong-typed values.

    This is the check that catches an upstream team silently renaming
    ``customer_id`` to ``cust_id`` before it breaks every downstream join.
    """
    present = list(rows[0].keys()) if rows else []
    missing = [c for c in expected_columns if c not in present]
    extra = [c for c in present if c not in expected_columns]

    type_errors: dict[str, int] = {}
    for col, type_name in expected_columns.items():
        if col in missing:
            continue
        bad = sum(
            1 for r in rows
            if not is_null(r.get(col)) and not _type_matches(r.get(col), type_name)
        )
        if bad:
            type_errors[col] = bad
    worst_type_pct = max(
        (_pct(n, len(rows)) for n in type_errors.values()), default=0.0
    )

    passed = (
        not missing
        and (allow_extra_columns or not extra)
        and worst_type_pct <= max_type_error_pct
    )
    problems = []
    if missing:
        problems.append(f"missing columns {missing}")
    if extra and not allow_extra_columns:
        problems.append(f"unexpected columns {extra}")
    if type_errors:
        problems.append(f"type errors {type_errors}")
    return _result(
        check_id=check_id, check_type="schema", dataset=dataset, passed=passed,
        severity=severity, metric_name="max_type_error_pct",
        metric_value=worst_type_pct, threshold=max_type_error_pct,
        message="Schema OK." if passed else "Schema problems: " + "; ".join(problems),
        details={
            "missing_columns": missing,
            "extra_columns": extra,
            "type_error_counts": type_errors,
        },
    )


# ---------------------------------------------------------------------------
# 4. Referential integrity
# ---------------------------------------------------------------------------

def check_referential_integrity(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    column: str,
    reference_values: Iterable[Any],
    max_orphan_pct: float = 0.0,
) -> CheckResult:
    """Fail if foreign-key values are missing from the reference dataset.

    Null foreign keys are ignored here (that is the not_null check's job);
    this check is only about values that point at nothing.
    """
    _require_columns(rows, [column])
    reference = set(reference_values)
    checked = [r.get(column) for r in rows if not is_null(r.get(column))]
    orphans = [v for v in checked if v not in reference]
    orphan_pct = _pct(len(orphans), len(checked))
    return _result(
        check_id=check_id, check_type="referential_integrity", dataset=dataset,
        passed=orphan_pct <= max_orphan_pct, severity=severity,
        metric_name="orphan_pct", metric_value=orphan_pct,
        threshold=max_orphan_pct,
        message=(
            f"{len(orphans)} of {len(checked)} '{column}' values have no match "
            f"in the reference data ({orphan_pct}%, allowed {max_orphan_pct}%)."
        ),
        details={"orphan_examples": sorted({str(v) for v in orphans})[:5]},
    )


# ---------------------------------------------------------------------------
# 5. Freshness
# ---------------------------------------------------------------------------

def _parse_datetime(value: Any) -> datetime | None:
    """Parse ISO dates/datetimes; return None instead of raising."""
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)
    if isinstance(value, str):
        text = value.strip().replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(text)
        except ValueError:
            return None
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    return None


def check_freshness(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    timestamp_column: str,
    max_age_hours: float,
    reference_time: str | datetime | None = None,
) -> CheckResult:
    """Fail if the newest record is older than ``max_age_hours``.

    ``reference_time`` exists for deterministic tests and backfills: judging
    a re-run of last Tuesday's data against *now* would always fail.
    """
    _require_columns(rows, [timestamp_column])
    now = _parse_datetime(reference_time) if reference_time else datetime.now(timezone.utc)
    if now is None:
        raise ValueError(f"Could not parse reference_time {reference_time!r} as ISO datetime")

    stamps = [t for t in (_parse_datetime(r.get(timestamp_column)) for r in rows) if t]
    if not stamps:
        return _result(
            check_id=check_id, check_type="freshness", dataset=dataset, passed=False,
            severity=severity, metric_name="age_hours", metric_value=float("inf"),
            threshold=max_age_hours,
            message=f"No parseable values in '{timestamp_column}'; cannot prove freshness.",
            details={"row_count": len(rows)},
        )
    newest = max(stamps)
    age_hours = round((now - newest).total_seconds() / 3600, 4)
    return _result(
        check_id=check_id, check_type="freshness", dataset=dataset,
        passed=age_hours <= max_age_hours, severity=severity,
        metric_name="age_hours", metric_value=age_hours, threshold=max_age_hours,
        message=(
            f"Newest '{timestamp_column}' is {newest.isoformat()}, "
            f"{age_hours}h old (allowed {max_age_hours}h)."
        ),
        details={"newest_value": newest.isoformat(), "reference_time": now.isoformat()},
    )


# ---------------------------------------------------------------------------
# 6. Reconciliation (totals vs an expected/control value)
# ---------------------------------------------------------------------------

def check_reconciliation(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    expected_row_count: int | None = None,
    sum_column: str | None = None,
    expected_sum: float | None = None,
    tolerance_pct: float = 0.0,
) -> CheckResult:
    """Compare row count and/or a column total against control totals.

    This is the finance-grade check: the source system says it sent
    1,000,000 rows totalling £4.2m; did we actually land that?
    """
    if expected_row_count is None and expected_sum is None:
        raise ValueError("reconciliation needs expected_row_count and/or expected_sum")

    diffs: dict[str, float] = {}
    if expected_row_count is not None:
        diffs["row_count_diff_pct"] = _diff_pct(len(rows), expected_row_count)
    actual_sum = None
    if expected_sum is not None:
        if not sum_column:
            raise ValueError("expected_sum requires sum_column")
        _require_columns(rows, [sum_column])
        actual_sum = round(
            sum(float(r[sum_column]) for r in rows if not is_null(r.get(sum_column))), 4
        )
        diffs["sum_diff_pct"] = _diff_pct(actual_sum, expected_sum)

    worst = max(diffs.values(), default=0.0)
    return _result(
        check_id=check_id, check_type="reconciliation", dataset=dataset,
        passed=worst <= tolerance_pct, severity=severity,
        metric_name="max_diff_pct", metric_value=worst, threshold=tolerance_pct,
        message=(
            f"Reconciliation diff {worst}% (tolerance {tolerance_pct}%): {diffs}."
        ),
        details={
            "actual_row_count": len(rows),
            "expected_row_count": expected_row_count,
            "actual_sum": actual_sum,
            "expected_sum": expected_sum,
            "diff_pct": diffs,
        },
    )


def _diff_pct(actual: float, expected: float) -> float:
    if expected == 0:
        return 0.0 if actual == 0 else float("inf")
    return round(100.0 * abs(actual - expected) / abs(expected), 4)


# ---------------------------------------------------------------------------
# 7. Value range / thresholds
# ---------------------------------------------------------------------------

def check_value_range(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    column: str,
    min_value: float | None = None,
    max_value: float | None = None,
    max_violation_pct: float = 0.0,
) -> CheckResult:
    """Fail if numeric values fall outside [min_value, max_value] too often.

    Catches the classics: negative order amounts, ages of 999, percentages
    over 100, sentinel values like -1 leaking into measures.
    """
    if min_value is None and max_value is None:
        raise ValueError("value_range needs min_value and/or max_value")
    _require_columns(rows, [column])

    checked = violations = 0
    examples: list[Any] = []
    for r in rows:
        value = r.get(column)
        if is_null(value):
            continue
        checked += 1
        try:
            number = float(value)
        except (TypeError, ValueError):
            violations += 1
            examples.append(value)
            continue
        if (min_value is not None and number < min_value) or (
            max_value is not None and number > max_value
        ):
            violations += 1
            if len(examples) < 5:
                examples.append(value)

    violation_pct = _pct(violations, checked)
    return _result(
        check_id=check_id, check_type="value_range", dataset=dataset,
        passed=violation_pct <= max_violation_pct, severity=severity,
        metric_name="violation_pct", metric_value=violation_pct,
        threshold=max_violation_pct,
        message=(
            f"{violations} of {checked} '{column}' values outside "
            f"[{min_value}, {max_value}] ({violation_pct}%, "
            f"allowed {max_violation_pct}%)."
        ),
        details={"violation_examples": examples},
    )


# ---------------------------------------------------------------------------
# 8. Allowed values (domain / enum check)
# ---------------------------------------------------------------------------

def check_allowed_values(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    column: str,
    allowed_values: Sequence[Any],
    max_invalid_pct: float = 0.0,
) -> CheckResult:
    """Fail if a status/category column contains values outside its domain."""
    _require_columns(rows, [column])
    allowed = set(allowed_values)
    checked = [r.get(column) for r in rows if not is_null(r.get(column))]
    invalid = [v for v in checked if v not in allowed]
    invalid_pct = _pct(len(invalid), len(checked))
    return _result(
        check_id=check_id, check_type="allowed_values", dataset=dataset,
        passed=invalid_pct <= max_invalid_pct, severity=severity,
        metric_name="invalid_pct", metric_value=invalid_pct,
        threshold=max_invalid_pct,
        message=(
            f"{len(invalid)} of {len(checked)} '{column}' values outside "
            f"{sorted(map(str, allowed))} ({invalid_pct}%, "
            f"allowed {max_invalid_pct}%)."
        ),
        details={"invalid_examples": sorted({str(v) for v in invalid})[:5]},
    )


# ---------------------------------------------------------------------------
# 9. Row count bounds
# ---------------------------------------------------------------------------

def check_row_count(
    rows: Rows,
    *,
    check_id: str,
    dataset: str,
    severity: Severity,
    min_rows: int = 1,
    max_rows: int | None = None,
) -> CheckResult:
    """Fail on empty or implausibly large extracts (truncated / doubled loads)."""
    count = len(rows)
    passed = count >= min_rows and (max_rows is None or count <= max_rows)
    return _result(
        check_id=check_id, check_type="row_count", dataset=dataset, passed=passed,
        severity=severity, metric_name="row_count", metric_value=float(count),
        threshold=float(min_rows),
        message=f"Row count {count} (expected {min_rows}..{max_rows or 'unbounded'}).",
        details={"min_rows": min_rows, "max_rows": max_rows},
    )
