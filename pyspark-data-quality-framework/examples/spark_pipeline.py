"""Databricks / PySpark version of the sample pipeline (cloud template).

Same config file, same gate, same audit table - but checks execute as
native Spark aggregations over Delta tables instead of in-memory rows.

NOT run in local CI (no Spark cluster there). Deploy as a Databricks Job
(see orchestration/databricks_job.yaml) or paste into a notebook attached
to a cluster with Unity Catalog access. Table names below are placeholders.
"""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from dq_framework import format_console, load_config  # noqa: E402
from dq_framework.spark_adapter import run_spark_checks, write_results_to_delta  # noqa: E402


def main() -> int:
    from pyspark.sql import SparkSession

    spark = SparkSession.active() or SparkSession.builder.appName("dq-orders").getOrCreate()

    # Bronze/silver tables in Unity Catalog (replace with your own).
    orders_df = spark.table("main.bronze.orders")
    customers_df = spark.table("main.silver.customers")

    config = load_config(REPO_ROOT / "config" / "checks.example.yaml")
    report = run_spark_checks(
        orders_df,
        config,
        reference_dfs={"customers": customers_df},
    )
    print(format_console(report))

    # Audit first, gate second: even a failed run must leave evidence.
    write_results_to_delta(report, "main.data_quality.dq_results")

    if not report.passed:
        # Raising fails the Databricks task, which triggers job alerts and
        # stops downstream tasks (publish) from running.
        raise RuntimeError(
            f"Data-quality gate FAILED for {report.dataset}: "
            f"{report.summary()['error_failures']}"
        )

    # Publish step would go here, e.g. MERGE INTO main.silver.orders ...
    print("Gate passed; safe to publish.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
