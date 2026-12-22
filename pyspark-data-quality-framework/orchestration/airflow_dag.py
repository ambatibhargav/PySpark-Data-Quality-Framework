"""Airflow DAG example: extract -> DQ gate -> publish.

Template only - it is syntax-checked in this repo, not executed (no Airflow
scheduler here). Copy into your DAGs folder and adapt paths/commands.

Key ideas worth stealing:
- The DQ task's exit code IS the gate: 0 = publish, 1 = stop the DAG.
  No custom XCom plumbing needed for the basic pattern.
- Audit/report artefacts are written even on failure, so on-call can see
  *why* the gate failed without re-running anything.
- No secrets in the DAG file: credentials come from Airflow Connections /
  Variables backed by your secret manager.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# Paths are environment-specific; inject them, never hardcode a laptop path.
REPO_PATH = os.environ.get("DQ_REPO_PATH", "/opt/airflow/dags/pyspark-data-quality-framework")
DATA_PATH = os.environ.get("DQ_ORDERS_PATH", "/data/bronze/orders/orders.csv")
CUSTOMERS_PATH = os.environ.get("DQ_CUSTOMERS_PATH", "/data/silver/customers/customers.csv")

default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    # Alerting is configured in Airflow (email/Slack callbacks), not here.
}

with DAG(
    dag_id="orders_data_quality_gate",
    description="Run config-driven DQ checks before publishing orders",
    default_args=default_args,
    schedule="0 6 * * *",  # daily 06:00; set schedule=None for manual-only
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["data-quality", "orders"],
) as dag:
    extract = EmptyOperator(task_id="extract_orders")
    # In production this is your real extract (ADF trigger, Spark job,
    # DatabricksRunNowOperator, S3To...Operator, etc.).

    run_dq_checks = BashOperator(
        task_id="run_dq_checks",
        bash_command=(
            f"cd {REPO_PATH} && PYTHONPATH=src python -m dq_framework.cli "
            f"--config config/checks.example.yaml "
            f"--data {DATA_PATH} "
            f"--reference customers={CUSTOMERS_PATH}:customer_id "
            f"--output output/dq_report_{{{{ ds }}}}.json"
        ),
        # Exit code 1 (gate FAIL) fails this task, so publish never runs.
    )

    publish = EmptyOperator(task_id="publish_orders")
    # Replace with the real load (MERGE into silver/gold, dbt run, etc.).

    extract >> run_dq_checks >> publish
