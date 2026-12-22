# PySpark Data Quality Framework

A reusable, config-driven data-quality framework for ETL/ELT pipelines:
declare checks in YAML, run them as a **gate** between raw (bronze) and
trusted (silver/gold) data, and record every result in an audit table for
trend reporting and governance evidence.

Built by **Bhargav Ambati** — UK Data Engineer (6+ years) working with
Azure Databricks, Azure Data Factory, PySpark, Delta Lake, and data
quality/governance. All data in this repo is synthetic; there is no
employer or customer data anywhere in it.

```mermaid
flowchart LR
    SRC["Source systems"] --> BRONZE[("Bronze<br/>raw Delta")]
    BRONZE --> DQ{{"DQ gate<br/>this framework"}}
    CFG["checks.yaml<br/>(in Git)"] --> DQ
    DQ -->|"PASS / WARN"| SILVER[("Silver / Gold<br/>trusted")]
    DQ -->|"FAIL"| ALERT["Stop pipeline + alert"]
    DQ --> AUDIT[("dq_results<br/>audit table")]
```

Full diagrams and design rationale: [docs/architecture.md](docs/architecture.md)

## Why this exists

Most pipelines fail silently: an upstream rename, a truncated extract, or a
duplicated load flows straight into dashboards, and the first "test" is a
stakeholder asking why revenue doubled. This framework makes quality
checks a standard, reviewed, auditable step in every pipeline:

- **Config, not code** — checks live in YAML under version control; adding a
  rule is a pull request a data owner can review.
- **Severity-aware gating** — `error` blocks publishing, `warn` publishes
  and alerts, `info` records trends. Not every defect should stop the business.
- **Audit history** — one row per check per run (`sql/dq_results_ddl.sql`),
  so "is quality drifting?" is a query, not a guess.
- **Testable core, scalable adapter** — check logic is pure Python (unit
  tests run in milliseconds, no JVM); the PySpark adapter runs the same
  config as native aggregations on Databricks, so big tables never get
  collected to the driver.

## Checks included

| Type | Catches | Key params |
|---|---|---|
| `not_null` | Missing keys/measures (incl. empty strings) | `columns`, `max_null_pct` |
| `no_duplicates` | Repeated business keys double-counting revenue | `key_columns`, `max_duplicate_pct` |
| `schema` | Upstream renames, missing/extra columns, wrong types | `expected_columns`, `allow_extra_columns` |
| `referential_integrity` | Foreign keys pointing at nothing | `column`, `reference`, `max_orphan_pct` |
| `freshness` | Stale feeds / silently stopped loads | `timestamp_column`, `max_age_hours` |
| `reconciliation` | Row-count / total mismatch vs control totals | `expected_row_count`, `expected_sum`, `tolerance_pct` |
| `value_range` | Negative amounts, sentinel values, absurd measures | `column`, `min_value`, `max_value` |
| `allowed_values` | Unknown status/category values | `column`, `allowed_values` |
| `row_count` | Empty or implausibly large extracts | `min_rows`, `max_rows` |

Thresholds are percentages (0–100), so rules survive volume growth.
See [config/checks.example.yaml](config/checks.example.yaml) for a fully
commented example covering all nine.

## Quick start (local, no Spark needed)

Requires Python 3.10+.

```bash
git clone <your-fork-url> pyspark-data-quality-framework
cd pyspark-data-quality-framework

python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pip install -e .

# 1. Run the sample pipeline on synthetic data
PYTHONPATH=src python examples/sample_pipeline.py

# 2. Or use the CLI directly (exit code is the gate: 0 pass, 1 fail, 2 bad config)
PYTHONPATH=src python -m dq_framework.cli \
  --config config/checks.example.yaml \
  --data data/sample_orders.csv \
  --reference customers=data/sample_customers.csv:customer_id \
  --output output/dq_report.json

# 3. Run the tests
python -m pytest -q
```

The demo data contains one deliberate defect — order `ORD-1012` references
customer `C999`, who does not exist — so the run reports **WARN** (the
referential-integrity check is `warn` severity) and still exits 0. Change
that check's severity to `error` in the config and re-run to see the gate
fail with exit code 1.

### Use it in your own pipeline

```python
from dq_framework import load_config, run_checks, format_console

config = load_config("config/checks.example.yaml")
report = run_checks(
    rows,  # list[dict] from your extract
    config,
    reference_data={"customers": valid_customer_ids},
)
print(format_console(report))
if not report.passed:
    raise RuntimeError(f"DQ gate failed: {report.summary()['error_failures']}")
```

## Running on Databricks / PySpark

`src/dq_framework/spark_adapter.py` implements the same checks as native
Spark aggregations (single-pass `agg()`, left-anti joins for referential
integrity — never `collect()` on the full table), returning the identical
report shape. [examples/spark_pipeline.py](examples/spark_pipeline.py)
shows the pattern: read bronze Delta tables → run checks → write audit rows
→ raise on gate failure so the job stops before publishing.

1. Create the audit tables: run [sql/dq_results_ddl.sql](sql/dq_results_ddl.sql)
   (Unity Catalog / Delta; [ANSI version](sql/dq_results_ddl_ansi.sql) for
   Postgres/Snowflake-style warehouses).
2. Adapt table names in `examples/spark_pipeline.py` and the job definition
   in [orchestration/databricks_job.yaml](orchestration/databricks_job.yaml).
3. Schedule it, or wire the gate into Airflow instead:
   [orchestration/airflow_dag.py](orchestration/airflow_dag.py).

## Repository layout

```
├── config/checks.example.yaml     # commented example config (all 9 check types)
├── data/                          # synthetic sample orders/customers
├── docs/architecture.md           # Mermaid diagrams + design decisions
├── examples/
│   ├── sample_pipeline.py         # local end-to-end demo (runs anywhere)
│   └── spark_pipeline.py          # Databricks version (cloud template)
├── orchestration/
│   ├── airflow_dag.py             # Airflow gate DAG (template)
│   └── databricks_job.yaml        # Databricks Jobs definition (template)
├── sql/
│   ├── dq_results_ddl.sql         # Delta/Unity Catalog audit + quarantine DDL
│   └── dq_results_ddl_ansi.sql    # portable ANSI version
├── src/dq_framework/
│   ├── checks.py                  # pure-Python check implementations
│   ├── engine.py                  # config -> checks -> gate decision
│   ├── models.py                  # CheckResult / DQReport / Severity
│   ├── config_loader.py           # YAML/JSON loading + validation
│   ├── reporting.py               # console / JSON / audit-row output
│   ├── spark_adapter.py           # PySpark implementations (separated)
│   └── cli.py                     # command-line gate (exit codes)
├── tests/                         # pytest suite for the core engine
└── .github/workflows/ci.yml       # CI: tests + syntax + YAML validation
```

## What is tested vs templated (honest note)

| Part | Status |
|---|---|
| Core checks, engine, config loader, reporting, CLI | **Unit-tested** (`tests/`, run in CI on every push) and exercised end-to-end by the sample pipeline on synthetic data. |
| Spark adapter (`spark_adapter.py`, `examples/spark_pipeline.py`) | **Template**: syntax-checked in CI, written against standard PySpark APIs, but **not executed against a live Spark/Databricks cluster** as part of this repo. Validate on your cluster with your tables before production use. |
| Airflow DAG, Databricks job YAML | **Templates**: syntax/YAML-validated; paths, schedules, node types and notification targets are placeholders to adapt. |
| SQL DDL | **Template**: standard Delta/ANSI DDL; adapt catalog/schema names to your workspace. |

This split is deliberate: the parts that encode *rules* are proven by
tests; the parts that encode *your environment* are clearly marked for
adaptation. No secrets are stored in this repo — credentials belong in
Airflow Connections, Databricks secret scopes, or GitHub Actions secrets.

## Interview Q&A

Questions this project is designed to answer, with the short version of
each answer. The code comments go deeper.

**Why separate pure-Python checks from the Spark adapter?**
Testability and cost. Rules ("what is a failure?") change often and must be
unit-tested in CI in milliseconds; scanning 500 GB needs Spark. One config
and one result shape serve both, so the fast tests genuinely protect the
production path instead of testing a toy copy of it.

**Why not just use Great Expectations / Soda / dbt tests?**
Often you should — they are mature. Building this shows the underlying
mechanics those tools hide: metric + threshold + severity, gating, audit
history, quarantine. The framework is also dependency-light (PyYAML only),
which matters in locked-down enterprise environments, and its audit table
can ingest results from those tools too.

**How do you stop bad data reaching dashboards?**
Gate between bronze and silver: error-severity failures fail the
orchestrator task (exit code / raised exception), so publish tasks never
run. Warnings publish but alert, because blocking the business on a minor
defect teaches people to bypass the gate.

**How do you handle a check that keeps failing because the source is
genuinely messy?**
Quarantine the bad rows, publish the good ones, and track the quarantine
rate as a metric with an owner and a fix date. Lowering a threshold
silently is how quality programmes die; making the defect visible and
owned is how they work.

**Freshness vs completeness — which matters more?**
Depends on the consumer. A regulatory report needs completeness and
reconciliation even if late; an operational dashboard needs freshness even
if slightly incomplete. That is exactly why severity and thresholds are
per-check config, agreed with data owners, not hardcoded.

**How would you scale this to hundreds of tables?**
Generate configs from table metadata (key columns, foreign keys, SLAs) for
the standard checks, keep hand-written config for business rules, run
checks in parallel per dataset, and monitor via the audit table
(`vw_dq_latest_gate`, daily pass-rate view) rather than per-pipeline logs.

**What would you add next?**
Anomaly detection on metric history (null-rate drift before it breaches),
row-level quarantine wiring in the Spark adapter, data-contract checks on
schema evolution, and Slack/Teams alerting from the orchestrator.

## Licence

MIT — see [LICENSE](LICENSE).
