-- ============================================================================
-- Data-quality audit table (portable ANSI SQL: PostgreSQL / Snowflake / SQL Server*)
-- ============================================================================
-- Same design as dq_results_ddl.sql for warehouses without Delta Lake.
-- * SQL Server: replace BOOLEAN with BIT, DOUBLE with FLOAT, TIMESTAMP with
--   DATETIME2, and drop the CHECK constraint syntax differences as needed.
-- ============================================================================

CREATE TABLE IF NOT EXISTS dq_results (
    run_id       VARCHAR(64)  NOT NULL,
    run_date     DATE         NOT NULL,
    dataset      VARCHAR(255) NOT NULL,
    check_id     VARCHAR(255) NOT NULL,
    check_type   VARCHAR(64)  NOT NULL,
    severity     VARCHAR(16)  NOT NULL CHECK (severity IN ('error', 'warn', 'info')),
    passed       BOOLEAN      NOT NULL,
    metric_name  VARCHAR(128) NOT NULL,
    metric_value DOUBLE PRECISION,
    threshold    DOUBLE PRECISION,
    message      TEXT,
    details      TEXT,  -- JSON evidence; use JSONB (Postgres) / VARIANT (Snowflake) if you query inside it often
    checked_at   TIMESTAMP    NOT NULL,
    PRIMARY KEY (run_id, check_id)
);

-- The two access patterns that matter: latest results per dataset, and
-- trend for a single check over time.
CREATE INDEX IF NOT EXISTS idx_dq_results_dataset_time
    ON dq_results (dataset, checked_at DESC);

CREATE INDEX IF NOT EXISTS idx_dq_results_check_time
    ON dq_results (check_id, checked_at DESC);

CREATE TABLE IF NOT EXISTS dq_quarantine (
    run_id         VARCHAR(64)  NOT NULL,
    run_date       DATE         NOT NULL,
    dataset        VARCHAR(255) NOT NULL,
    check_id       VARCHAR(255) NOT NULL,
    reason         TEXT,
    record_json    TEXT         NOT NULL,
    quarantined_at TIMESTAMP    NOT NULL
);
