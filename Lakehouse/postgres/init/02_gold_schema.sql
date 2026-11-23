-- 02_gold_schema.sql
-- Create gold schema and tables for fast analytics and Superset dashboards

\c boc_lakehouse;

CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Hourly transaction volume across channels
CREATE TABLE IF NOT EXISTS gold.txn_volume_hourly (
    dt DATE NOT NULL,
    hour_of_day INT NOT NULL,
    source_system VARCHAR(64) NOT NULL,
    channel VARCHAR(64) NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    txn_count BIGINT DEFAULT 0,
    total_amount NUMERIC(20, 2) DEFAULT 0.00,
    avg_amount NUMERIC(20, 2) DEFAULT 0.00,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, hour_of_day, source_system, channel, event_type)
);

-- 2. ATM/CDM/CRM Network health snapshots
CREATE TABLE IF NOT EXISTS gold.atm_health_snapshot (
    dt DATE NOT NULL,
    hour_of_day INT NOT NULL,
    atm_id VARCHAR(32) NOT NULL,
    atm_type VARCHAR(32),
    state VARCHAR(32),
    cash_level_pct INT,
    branch_code VARCHAR(32),
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, hour_of_day, atm_id)
);

-- 3. Card authorization metrics and approval rates
CREATE TABLE IF NOT EXISTS gold.card_auth_summary (
    dt DATE NOT NULL,
    network VARCHAR(32) NOT NULL,
    card_type VARCHAR(32) NOT NULL,
    entry_mode VARCHAR(32) NOT NULL,
    total_auths BIGINT DEFAULT 0,
    approved_count BIGINT DEFAULT 0,
    approval_rate NUMERIC(5, 4) DEFAULT 0.0000,
    avg_amount NUMERIC(20, 2) DEFAULT 0.00,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, network, card_type, entry_mode)
);

-- 4. Single Customer View (Pseudonymized KYC & Account rollup)
CREATE TABLE IF NOT EXISTS gold.customer_360 (
    dt DATE NOT NULL,
    masked_customer_id VARCHAR(64) NOT NULL,
    segment VARCHAR(64),
    district VARCHAR(64),
    language VARCHAR(16),
    account_count INT DEFAULT 0,
    kyc_status VARCHAR(32),
    risk_rating VARCHAR(32),
    loan_count INT DEFAULT 0,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, masked_customer_id)
);

-- 5. Treasury foreign exchange latest rate board
CREATE TABLE IF NOT EXISTS gold.fx_rates_latest (
    dt DATE NOT NULL,
    pair VARCHAR(16) NOT NULL,
    buy NUMERIC(12, 4) NOT NULL,
    sell NUMERIC(12, 4) NOT NULL,
    mid NUMERIC(12, 4) NOT NULL,
    source VARCHAR(64),
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, pair)
);

-- 6. Fraud and AML monitoring dashboard
CREATE TABLE IF NOT EXISTS gold.fraud_alert_dashboard (
    dt DATE NOT NULL,
    hour_of_day INT NOT NULL,
    severity VARCHAR(32) NOT NULL,
    alert_count BIGINT DEFAULT 0,
    case_count BIGINT DEFAULT 0,
    str_count BIGINT DEFAULT 0,
    top_rule VARCHAR(64),
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, hour_of_day, severity)
);

-- 7. Interbank settlement positions (CEFTS, LankaQR, RTGS)
CREATE TABLE IF NOT EXISTS gold.interbank_net_positions (
    dt DATE NOT NULL,
    counter_bank VARCHAR(128) NOT NULL,
    cefts_out_total NUMERIC(20, 2) DEFAULT 0.00,
    cefts_in_total NUMERIC(20, 2) DEFAULT 0.00,
    net_position NUMERIC(20, 2) DEFAULT 0.00,
    txn_count BIGINT DEFAULT 0,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, counter_bank)
);

-- 8. Digital Banking Channel usage (BOC Flex, Internet Banking)
CREATE TABLE IF NOT EXISTS gold.channel_usage_daily (
    dt DATE NOT NULL,
    source_system VARCHAR(64) NOT NULL,
    feature VARCHAR(64) NOT NULL,
    sessions BIGINT DEFAULT 0,
    unique_users BIGINT DEFAULT 0,
    failures BIGINT DEFAULT 0,
    failure_rate NUMERIC(5, 4) DEFAULT 0.0000,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, source_system, feature)
);

-- 9. Loan portfolio and arrears classification
CREATE TABLE IF NOT EXISTS gold.lending_portfolio (
    dt DATE NOT NULL,
    product VARCHAR(64) NOT NULL,
    dpd_bucket VARCHAR(32) NOT NULL,
    loan_count BIGINT DEFAULT 0,
    total_outstanding NUMERIC(20, 2) DEFAULT 0.00,
    avg_outstanding NUMERIC(20, 2) DEFAULT 0.00,
    stage_1_count BIGINT DEFAULT 0,
    stage_2_count BIGINT DEFAULT 0,
    stage_3_count BIGINT DEFAULT 0,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, product, dpd_bucket)
);

-- 10. Inward remittances from overseas Sri Lankan workers
CREATE TABLE IF NOT EXISTS gold.remittance_inflows (
    dt DATE NOT NULL,
    sender_country VARCHAR(64) NOT NULL,
    currency VARCHAR(8) NOT NULL,
    txn_count BIGINT DEFAULT 0,
    total_fcy NUMERIC(20, 2) DEFAULT 0.00,
    total_lkr NUMERIC(20, 2) DEFAULT 0.00,
    avg_rate NUMERIC(10, 4) DEFAULT 0.0000,
    _lineage_job_id VARCHAR(128),
    _lineage_processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (dt, sender_country, currency)
);

-- Permissions
GRANT USAGE ON SCHEMA gold TO boc_user;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA gold TO boc_user;
