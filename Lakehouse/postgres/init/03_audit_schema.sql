-- 03_audit_schema.sql
-- Create audit schema and tables for ingest logging, job execution metrics, and data quality tracking

\c boc_lakehouse;

CREATE SCHEMA IF NOT EXISTS audit;

-- Ingestion tracking per file and system
CREATE TABLE IF NOT EXISTS audit.ingest_log (
    id SERIAL PRIMARY KEY,
    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    job_name VARCHAR(64) DEFAULT 'bronze_ingest',
    source_system VARCHAR(64),
    layer VARCHAR(32) NOT NULL,
    file_path TEXT,
    files_processed INT DEFAULT 0,
    rows_written BIGINT DEFAULT 0,
    record_count INT DEFAULT 0,
    bytes_written BIGINT DEFAULT 0,
    job_id VARCHAR(128),
    status VARCHAR(32) DEFAULT 'SUCCESS',
    message TEXT
);

-- Spark & job run telemetry
CREATE TABLE IF NOT EXISTS audit.job_runs (
    id SERIAL PRIMARY KEY,
    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    job_name VARCHAR(64) NOT NULL,
    job_id VARCHAR(128) NOT NULL,
    started_at TIMESTAMP NOT NULL,
    finished_at TIMESTAMP,
    duration_ms INT,
    status VARCHAR(32) DEFAULT 'RUNNING',
    records_in BIGINT DEFAULT 0,
    records_out BIGINT DEFAULT 0,
    error_msg TEXT
);

-- Data quality violations flagged during validation
CREATE TABLE IF NOT EXISTS audit.dq_violations (
    id SERIAL PRIMARY KEY,
    logged_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    source_system VARCHAR(64) NOT NULL,
    field_name VARCHAR(64),
    violation_type VARCHAR(64) NOT NULL,
    violation_value TEXT,
    record_count INT DEFAULT 1,
    job_id VARCHAR(128)
);

CREATE INDEX IF NOT EXISTS idx_dq_violations_system ON audit.dq_violations(source_system, logged_at);
CREATE INDEX IF NOT EXISTS idx_job_runs_name ON audit.job_runs(job_name, started_at);
CREATE INDEX IF NOT EXISTS idx_ingest_log_system ON audit.ingest_log(source_system, logged_at);

-- Permissions
GRANT USAGE ON SCHEMA audit TO boc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA audit TO boc_user;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA audit TO boc_user;
