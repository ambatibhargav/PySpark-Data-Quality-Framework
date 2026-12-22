# Architecture

## Where the gate sits in a lakehouse pipeline

```mermaid
flowchart LR
    SRC["Source systems<br/>(APIs, files, databases)"] --> ADF["Ingestion<br/>Azure Data Factory / Auto Loader"]
    ADF --> BRONZE[("Bronze<br/>raw Delta tables")]
    BRONZE --> DQ{{"Data-quality gate<br/>this framework"}}
    CFG["checks.yaml<br/>config in Git"] --> DQ
    REF[("Reference / dimension<br/>tables")] --> DQ
    DQ -->|"PASS / WARN"| SILVER[("Silver / Gold<br/>trusted data")]
    DQ -->|"FAIL: stop pipeline"| ALERT["Alert data owners<br/>Airflow / Databricks Jobs"]
    DQ --> AUDIT[("dq_results<br/>audit table")]
    DQ --> QUAR[("dq_quarantine<br/>rejected rows")]
    SILVER --> BI["BI / ML / downstream consumers"]
    AUDIT --> GOV["Governance reporting<br/>pass-rate trends, SLAs"]
```

The principle: **bad data is stopped at the boundary**, before it reaches
silver/gold and every dashboard built on top. Fixing a report is easy;
un-publishing wrong numbers that finance already saw is not.

## Inside the framework

```mermaid
flowchart TD
    subgraph core["Core engine - pure Python, unit-tested, no Spark"]
        MODELS["models.py<br/>CheckResult, DQReport, Severity"]
        CHECKS["checks.py<br/>9 check types on list-of-dicts"]
        ENGINE["engine.py<br/>config -> checks -> gate decision"]
        LOADER["config_loader.py<br/>YAML / JSON + validation"]
        REPORT["reporting.py<br/>console, JSON, audit rows"]
    end
    subgraph adapters["Adapters - run where the data lives"]
        SPARK["spark_adapter.py<br/>native Spark aggregations<br/>(Databricks template)"]
        CLI["cli.py<br/>CSV files, exit-code gate"]
    end
    CFG2["config/checks.example.yaml"] --> LOADER --> ENGINE
    ENGINE --> CHECKS --> MODELS
    CLI --> ENGINE
    SPARK --> MODELS
    ENGINE --> REPORT
    SPARK --> REPORT
    REPORT --> AUDIT2[("dq_results audit table<br/>sql/dq_results_ddl.sql")]
```

## Design decisions

| Decision | Why |
|---|---|
| Check logic is pure Python; Spark is an adapter | Rules are testable in milliseconds in CI with no JVM/cluster. The Spark path reuses the same config and result shape, so reporting/gating/audit never fork. |
| Config in YAML, versioned in Git | Adding a rule is a reviewed pull request, not a code deploy. Data owners can read the rules that protect their dataset. |
| Severity levels (`error` / `warn` / `info`) | Not every defect should stop the business. Errors block publishing; warnings publish + alert; info builds trend history. |
| Thresholds as percentages | "0.5% nulls allowed" survives volume growth; "max 100 nulls" does not. |
| One audit row per check per run | Enables trend/SLA reporting and audit evidence ("what did you check, when, what happened?"). |
| Quarantine instead of drop | Rejected rows stay available for root-cause analysis and replay after an upstream fix. |
| Reference data passed in, not baked into config | Valid customer/product ids change daily; the config should not. |
| Exit code is the gate contract | Airflow/Databricks Jobs already understand task failure. No bespoke signalling needed. |

## Extension points

- **New check type:** add a function in `checks.py`, register it in
  `engine.CHECK_REGISTRY`, optionally add a Spark version in
  `spark_adapter.py`. Config, reporting and DDL need no changes.
- **New engine:** anything that can produce `CheckResult`s (dbt tests,
  Great Expectations, Soda) can feed the same audit table and gate.
- **Alerting:** hook `report.gate_status` into Slack/Teams/email from the
  orchestrator; keep notification credentials in the orchestrator's secret
  store, never in this repo.
