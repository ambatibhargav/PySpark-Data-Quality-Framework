-- ============================================================================
-- Data-quality audit tables (Delta Lake / Databricks Unity Catalog dialect)
-- ============================================================================
-- Purpose: every check execution writes one row to dq_results. That history
-- is what turns data quality from "the pipeline failed" into governance
-- evidence: trends, SLA reporting, and proof for auditors of what was
-- checked, when, and with what outcome.
--
-- Adapt the catalog/schema names (main.data_quality) to your workspace.
-- For a non-Databricks warehouse, see dq_results_ddl_ansi.sql.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS main.data_quality
COMMENT 'Data-quality audit and quarantine tables';

-- ----------------------------------------------------------------------------
-- 1. dq_results: one row per check per run (the core audit table)
-- ----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS main.data_quality.dq_results (
    run_id        STRING  NOT NULL COMMENT 'Ties all checks from one pipeline run together',
    run_date      DATE    NOT NULL COMMENT 'Partition column (date of checked_at)',
    dataset       STRING  NOT NULL COMMENT 'Logical dataset name from the check config',
    check_id      STRING  NOT NULL COMMENT 'Stable check identifier from config; never rename casually',
    check_type    STRING  NOT NULL COMMENT 'not_null | no_duplicates | schema | referential_integrity | freshness | reconciliation | value_range | allowed_values | row_count',
    severity      STRING  NOT NULL COMMENT 'error | warn | info',
    passed        BOOLEAN NOT NULL,
    metric_name   STRING  NOT NULL COMMENT 'e.g. max_null_pct, orphan_pct, age_hours',
    metric_value  DOUBLE           COMMENT 'Measured value (percentages are 0-100)',
    threshold     DOUBLE           COMMENT 'Configured limit the metric was judged against',
    message       STRING           COMMENT 'Human-readable explanation for on-call engineers',
    details       STRING           COMMENT 'JSON evidence: per-column breakdowns, example bad values',
    checked_at    TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (run_date)
COMMENT 'One row per data-quality check execution; append-only audit history'
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact'   = 'true'
);

-- ----------------------------------------------------------------------------
-- 2. dq_quarantine: rows that failed error-severity checks
-- ----------------------------------------------------------------------------
-- Quarantining (instead of dropping or silently loading) bad rows means:
-- downstream consumers see only trusted data, and the bad rows remain
-- available for root-cause analysis and replay after an upstream fix.
CREATE TABLE IF NOT EXISTS main.data_quality.dq_quarantine (
    run_id        STRING  NOT NULL,
    run_date      DATE    NOT NULL,
    dataset       STRING  NOT NULL,
    check_id      STRING  NOT NULL COMMENT 'Check that rejected the row',
    reason        STRING           COMMENT 'Why the row was rejected',
    record_json   STRING  NOT NULL COMMENT 'Full rejected record as JSON (schema-flexible)',
    quarantined_at TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (run_date)
COMMENT 'Rejected records awaiting investigation / replay';

-- ----------------------------------------------------------------------------
-- 3. Views: the questions people actually ask
-- ----------------------------------------------------------------------------

-- Latest gate status per dataset (for dashboards / alerting).
CREATE OR REPLACE VIEW main.data_quality.vw_dq_latest_gate AS
WITH latest_run AS (
    SELECT dataset, MAX(checked_at) AS latest_checked_at
    FROM main.data_quality.dq_results
    GROUP BY dataset
)
SELECT
    r.dataset,
    r.run_id,
    MAX(r.checked_at) AS checked_at,
    CASE
        WHEN SUM(CASE WHEN NOT r.passed AND r.severity = 'error' THEN 1 ELSE 0 END) > 0
            THEN 'FAIL'
        WHEN SUM(CASE WHEN NOT r.passed AND r.severity = 'warn' THEN 1 ELSE 0 END) > 0
            THEN 'WARN'
        ELSE 'PASS'
    END AS gate_status,
    COUNT(*) AS total_checks,
    SUM(CASE WHEN r.passed THEN 1 ELSE 0 END) AS passed_checks
FROM main.data_quality.dq_results r
JOIN latest_run l
  ON r.dataset = l.dataset AND r.checked_at <= l.latest_checked_at
GROUP BY r.dataset, r.run_id;

-- Daily pass rate per dataset (trend / SLA reporting).
CREATE OR REPLACE VIEW main.data_quality.vw_dq_daily_pass_rate AS
SELECT
    run_date,
    dataset,
    COUNT(*) AS checks_run,
    ROUND(100.0 * SUM(CASE WHEN passed THEN 1 ELSE 0 END) / COUNT(*), 2) AS pass_rate_pct,
    SUM(CASE WHEN NOT passed AND severity = 'error' THEN 1 ELSE 0 END) AS error_failures
FROM main.data_quality.dq_results
GROUP BY run_date, dataset;

-- Metric trend for one check (swap in your check_id): is quality drifting
-- before it breaches? This is the early-warning query.
-- SELECT run_date, metric_value, threshold, passed
-- FROM main.data_quality.dq_results
-- WHERE check_id = 'orders_key_columns_not_null'
-- ORDER BY checked_at;
