"""PySpark adapter: the same checks, executed where the data lives.

Why a separate adapter?
-----------------------
The pure-Python checks in ``checks.py`` need rows in memory. That is perfect
for unit tests and small extracts, and completely wrong for a 500 GB Delta
table: ``df.collect()`` would drag the whole table onto the driver and kill
the job. This module implements the high-value checks as native Spark
aggregations instead, so only a handful of summary numbers ever reach the
driver. Both paths return the same ``CheckResult`` shape, so reporting,
gating and the audit table do not care which engine ran.

Honesty note: this module is a cloud template. It is syntax-checked locally
but was NOT executed against a Spark cluster in this repo's CI (that would
make every push slow and flaky). Run it on Databricks / EMR / Synapse Spark
and validate against your own tables before trusting it in production.
See the README section "What is tested vs templated".

PySpark is imported lazily inside functions so that importing this module
(e.g. in CI without Spark installed) never fails.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Mapping, Sequence

from .engine import ConfigError, validate_config
from .models import CheckResult, DQReport, Severity, new_run_id

if TYPE_CHECKING:  # pragma: no cover - typing only
    from pyspark.sql import DataFrame


def _require_pyspark():
    try:
        from pyspark.sql import functions as F
    except ImportError as exc:  # pragma: no cover - depends on environment
        raise ImportError(
            "PySpark is not installed. On Databricks it is preinstalled; "
            "locally run `pip install pyspark` (needs a JVM) or use the "
            "pure-Python engine in dq_framework.engine."
        ) from exc
    return F


def _pct(part: float, whole: float) -> float:
    return round(100.0 * part / whole, 4) if whole else 0.0


# ---------------------------------------------------------------------------
# Individual Spark checks. Each does ONE aggregation pass where possible:
# Spark jobs are billed by cluster time, so "one scan per check" adds up.
# ---------------------------------------------------------------------------

def spark_not_null(df: "DataFrame", *, columns: Sequence[str],
                   max_null_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    total = df.count()
    # count(when(isnull or blank)) per column, all in a single agg().
    exprs = [
        F.sum(F.when(F.col(c).isNull() | (F.trim(F.col(c).cast("string")) == ""), 1)
              .otherwise(0)).alias(c)
        for c in columns
    ]
    row = df.agg(*exprs).collect()[0].asDict() if total else {c: 0 for c in columns}
    per_column = {c: _pct(row[c] or 0, total) for c in columns}
    return max(per_column.values(), default=0.0), {"null_pct_by_column": per_column}


def spark_no_duplicates(df: "DataFrame", *, key_columns: Sequence[str],
                        max_duplicate_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    total = df.count()
    distinct = df.select(*key_columns).distinct().count()
    extra = total - distinct
    return _pct(extra, total), {"duplicate_rows": extra, "distinct_keys": distinct}


def spark_schema(df: "DataFrame", *, expected_columns: Mapping[str, str],
                 allow_extra_columns: bool = True,
                 max_type_error_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    """Column presence check against the DataFrame schema.

    Type checking is intentionally shallow here: Spark is strongly typed, so
    a column that exists already has *a* type. Mapping Spark types to the
    config vocabulary (string/integer/...) is shown for the common cases;
    extend ``_SPARK_TYPE_MAP`` for decimal/array/struct columns.
    """
    present = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    missing = [c for c in expected_columns if c not in present]
    extra = [c for c in present if c not in expected_columns]
    type_mismatch = {
        c: present[c]
        for c, wanted in expected_columns.items()
        if c in present and not _spark_type_matches(present[c], wanted)
    }
    # Encode structural failure as a metric above any sane threshold.
    metric = 100.0 if (missing or type_mismatch or (extra and not allow_extra_columns)) else 0.0
    return metric, {
        "missing_columns": missing,
        "extra_columns": extra,
        "type_mismatches": type_mismatch,
        "actual_schema": present,
    }


_SPARK_TYPE_MAP = {
    "string": {"string"},
    "integer": {"int", "bigint", "smallint", "tinyint"},
    "float": {"double", "float", "decimal", "int", "bigint"},
    "boolean": {"boolean"},
    "date": {"date"},
    "timestamp": {"timestamp"},
}


def _spark_type_matches(spark_type: str, wanted: str) -> bool:
    base = spark_type.split("(")[0]  # decimal(18,2) -> decimal
    return base in _SPARK_TYPE_MAP.get(wanted, set())


def spark_freshness(df: "DataFrame", *, timestamp_column: str,
                    max_age_hours: float,
                    reference_time: str | None = None) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    newest = df.agg(F.max(F.col(timestamp_column)).alias("newest")).collect()[0]["newest"]
    if newest is None:
        return float("inf"), {"newest_value": None}
    from .checks import _parse_datetime
    from datetime import datetime, timezone

    now = _parse_datetime(reference_time) if reference_time else datetime.now(timezone.utc)
    newest_dt = _parse_datetime(newest)
    age_hours = round((now - newest_dt).total_seconds() / 3600, 4)
    return age_hours, {"newest_value": str(newest)}


def spark_value_range(df: "DataFrame", *, column: str,
                      min_value: float | None = None,
                      max_value: float | None = None,
                      max_violation_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    condition = F.lit(False)
    if min_value is not None:
        condition = condition | (F.col(column) < min_value)
    if max_value is not None:
        condition = condition | (F.col(column) > max_value)
    row = df.agg(
        F.count(F.col(column)).alias("checked"),
        F.sum(F.when(condition, 1).otherwise(0)).alias("violations"),
    ).collect()[0]
    return _pct(row["violations"] or 0, row["checked"] or 0), {
        "checked": row["checked"], "violations": row["violations"] or 0,
    }


def spark_allowed_values(df: "DataFrame", *, column: str,
                         allowed_values: Sequence[Any],
                         max_invalid_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    row = df.agg(
        F.count(F.col(column)).alias("checked"),
        F.sum(F.when(~F.col(column).isin(list(allowed_values)), 1).otherwise(0))
        .alias("invalid"),
    ).collect()[0]
    return _pct(row["invalid"] or 0, row["checked"] or 0), {
        "checked": row["checked"], "invalid": row["invalid"] or 0,
    }


def spark_referential_integrity(df: "DataFrame", reference_df: "DataFrame", *,
                                column: str, reference_column: str | None = None,
                                max_orphan_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    """Left-anti join: fact rows whose key has no match in the dimension.

    Prefer a broadcast join when the reference table is small
    (``F.broadcast(reference_df)``); Spark usually decides this itself via
    ``spark.sql.autoBroadcastJoinThreshold``.
    """
    ref_col = reference_column or column
    checked = df.filter(df[column].isNotNull()).count()
    orphans = (
        df.filter(df[column].isNotNull())
        .join(reference_df.select(ref_col).distinct(),
              df[column] == reference_df[ref_col], "left_anti")
        .count()
    )
    return _pct(orphans, checked), {"checked": checked, "orphans": orphans}


def spark_reconciliation(df: "DataFrame", *, expected_row_count: int | None = None,
                         sum_column: str | None = None,
                         expected_sum: float | None = None,
                         tolerance_pct: float = 0.0) -> tuple[float, dict[str, Any]]:
    F = _require_pyspark()
    from .checks import _diff_pct

    diffs: dict[str, float] = {}
    actual_rows = df.count()
    if expected_row_count is not None:
        diffs["row_count_diff_pct"] = _diff_pct(actual_rows, expected_row_count)
    actual_sum = None
    if expected_sum is not None:
        actual_sum = df.agg(F.sum(F.col(sum_column))).collect()[0][0] or 0.0
        diffs["sum_diff_pct"] = _diff_pct(float(actual_sum), expected_sum)
    return max(diffs.values(), default=0.0), {
        "actual_row_count": actual_rows, "actual_sum": actual_sum, "diff_pct": diffs,
    }


def spark_row_count(df: "DataFrame", *, min_rows: int = 1,
                    max_rows: int | None = None) -> tuple[float, dict[str, Any]]:
    count = df.count()
    return float(count), {"min_rows": min_rows, "max_rows": max_rows}


# check type -> (function, metric_name, threshold param name)
_SPARK_CHECKS = {
    "not_null": (spark_not_null, "max_null_pct", "max_null_pct"),
    "no_duplicates": (spark_no_duplicates, "duplicate_pct", "max_duplicate_pct"),
    "schema": (spark_schema, "max_type_error_pct", "max_type_error_pct"),
    "freshness": (spark_freshness, "age_hours", "max_age_hours"),
    "value_range": (spark_value_range, "violation_pct", "max_violation_pct"),
    "allowed_values": (spark_allowed_values, "invalid_pct", "max_invalid_pct"),
    "reconciliation": (spark_reconciliation, "max_diff_pct", "tolerance_pct"),
    "row_count": (spark_row_count, "row_count", "min_rows"),
}


def run_spark_checks(
    df: "DataFrame",
    config: Mapping[str, Any],
    *,
    reference_dfs: Mapping[str, "DataFrame"] | None = None,
    run_id: str | None = None,
) -> DQReport:
    """Run the configured checks natively in Spark; same report as the local engine.

    Referential-integrity checks resolve ``params.reference`` against
    ``reference_dfs`` (name -> DataFrame), mirroring the local engine.
    """
    _require_pyspark()
    validate_config(config)
    dataset = str(config["dataset"])
    run_id = run_id or new_run_id()
    reference_dfs = reference_dfs or {}
    results: list[CheckResult] = []

    for entry in config["checks"]:
        params = dict(entry.get("params", {}))
        severity = Severity.parse(entry.get("severity", "error"))
        check_type = entry["type"]

        if check_type == "referential_integrity":
            ref_name = params.pop("reference", None)
            if ref_name not in reference_dfs:
                raise ConfigError(
                    f"Check {entry['id']!r} needs reference DataFrame {ref_name!r}; "
                    f"supplied: {sorted(reference_dfs)}"
                )
            metric, details = spark_referential_integrity(
                df, reference_dfs[ref_name], **params
            )
            metric_name, threshold = "orphan_pct", params.get("max_orphan_pct", 0.0)
            passed = metric <= threshold
        elif check_type in _SPARK_CHECKS:
            func, metric_name, threshold_param = _SPARK_CHECKS[check_type]
            metric, details = func(df, **params)
            threshold = params.get(threshold_param, 0.0)
            if check_type == "row_count":
                passed = metric >= params.get("min_rows", 1) and (
                    params.get("max_rows") is None or metric <= params["max_rows"]
                )
            else:
                passed = metric <= threshold
        else:  # pragma: no cover - validate_config already rejects unknowns
            raise ConfigError(f"No Spark implementation for check type {check_type!r}")

        results.append(CheckResult(
            check_id=str(entry["id"]), check_type=check_type, dataset=dataset,
            passed=passed, severity=severity, metric_name=metric_name,
            metric_value=float(metric), threshold=float(threshold),
            message=f"{metric_name}={metric} (threshold {threshold})",
            run_id=run_id, details=details,
        ))

    return DQReport(dataset=dataset, run_id=run_id, results=results)


def write_results_to_delta(report: DQReport, table: str) -> None:
    """Append audit rows to a Delta/Unity Catalog table (Databricks template).

    ``table`` is a three-part Unity Catalog name, e.g.
    ``main.data_quality.dq_results``. The table must already exist
    (see ``sql/dq_results_ddl.sql``). Not executed in local CI.
    """
    from pyspark.sql import SparkSession

    from .reporting import to_audit_rows

    spark = SparkSession.active()
    if spark is None:  # pragma: no cover - cluster-only path
        raise RuntimeError("No active SparkSession; run this on a Spark cluster.")
    rows = to_audit_rows(report)
    # createDataFrame infers types from the dicts; for strict schema control
    # pass an explicit StructType matching the DDL instead.
    spark.createDataFrame(rows).write.format("delta").mode("append").saveAsTable(table)
