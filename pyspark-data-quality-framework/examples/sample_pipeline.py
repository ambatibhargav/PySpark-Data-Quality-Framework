"""Sample pipeline: load -> check -> gate -> publish (or quarantine).

Runs locally with no Spark and no cloud account, using the synthetic CSVs
in ``data/``. It demonstrates the shape every production pipeline should
have:

    extract  ->  data-quality gate  ->  publish trusted data
                      |
                      +-> audit rows (here: JSON file; in prod: Delta table)
                      +-> FAIL stops the pipeline before bad data spreads

Run from the repo root:
    PYTHONPATH=src python examples/sample_pipeline.py
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

# Make the src/ layout importable without installing the package.
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "src"))

from dq_framework import format_console, load_config, run_checks, to_audit_rows  # noqa: E402
from dq_framework.cli import read_csv_rows  # noqa: E402


def main() -> int:
    # 1. Extract (in production: ADF copy activity / Databricks read from
    #    ADLS Gen2 bronze layer; here: synthetic CSV).
    orders = read_csv_rows(REPO_ROOT / "data" / "sample_orders.csv")
    customers = read_csv_rows(REPO_ROOT / "data" / "sample_customers.csv")
    print(f"Extracted {len(orders)} orders, {len(customers)} customers (synthetic data).")

    # 2. Run the configured checks. Reference data is passed in, not baked
    #    into the config, because valid customer ids change every day.
    config = load_config(REPO_ROOT / "config" / "checks.example.yaml")
    report = run_checks(
        orders,
        config,
        reference_data={"customers": [c["customer_id"] for c in customers]},
    )
    print()
    print(format_console(report))

    # 3. Persist audit rows. Locally a JSON file; on Databricks this is
    #    spark_adapter.write_results_to_delta(report, "main.data_quality.dq_results").
    output_dir = REPO_ROOT / "output"
    output_dir.mkdir(exist_ok=True)
    audit_path = output_dir / "dq_audit_rows.json"
    audit_path.write_text(
        json.dumps(to_audit_rows(report), indent=2), encoding="utf-8"
    )
    print(f"\nAudit rows written to {audit_path.relative_to(REPO_ROOT)}")

    # 4. The gate. ERROR failures block publishing; warnings publish + alert.
    if not report.passed:
        print("\nGATE: FAIL - data NOT published. Investigate error failures above.")
        return 1
    if report.gate_status == "WARN":
        print("\nGATE: WARN - publishing, but alerting data owners about warnings.")
    else:
        print("\nGATE: PASS - publishing to silver/gold.")
    print("(Publish step is a no-op in this local demo.)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
