-- BOC Lakehouse - Governance Databases
-- Creates databases and users for Keycloak, Ranger, Atlas
-- Run after core databases are initialized

-- Keycloak connects to boc_lakehouse and stores its tables in this schema.
\c boc_lakehouse;
CREATE SCHEMA IF NOT EXISTS keycloak AUTHORIZATION CURRENT_USER;

-- ========================================================================
-- KEYCLOAK DATABASE
-- ========================================================================
CREATE DATABASE keycloak_db;
CREATE USER keycloak_user WITH ENCRYPTED PASSWORD 'KeycloakDB2026!';
GRANT ALL PRIVILEGES ON DATABASE keycloak_db TO keycloak_user;
ALTER USER keycloak_user CREATEDB;

\c keycloak_db;
GRANT ALL ON SCHEMA public TO keycloak_user;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO keycloak_user;

-- ========================================================================
-- RANGER DATABASE
-- ========================================================================
CREATE DATABASE ranger_db;
CREATE USER ranger_admin WITH ENCRYPTED PASSWORD 'RangerAdmin2026!';
GRANT ALL PRIVILEGES ON DATABASE ranger_db TO ranger_admin;
ALTER USER ranger_admin CREATEDB;

\c ranger_db;
GRANT ALL ON SCHEMA public TO ranger_admin;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO ranger_admin;

-- Ranger audit user (read-only for reporting)
CREATE USER ranger_audit WITH ENCRYPTED PASSWORD 'RangerAudit2026!';
GRANT CONNECT ON DATABASE ranger_db TO ranger_audit;
GRANT USAGE ON SCHEMA public TO ranger_audit;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ranger_audit;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO ranger_audit;

-- ========================================================================
-- ATLAS DATABASE
-- ========================================================================
CREATE DATABASE atlas_db;
CREATE USER atlas_admin WITH ENCRYPTED PASSWORD 'AtlasAdmin2026!';
GRANT ALL PRIVILEGES ON DATABASE atlas_db TO atlas_admin;
ALTER USER atlas_admin CREATEDB;

\c atlas_db;
GRANT ALL ON SCHEMA public TO atlas_admin;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO atlas_admin;

-- Atlas read-only user (for reporting/BI)
CREATE USER atlas_readonly WITH ENCRYPTED PASSWORD 'AtlasReadOnly2026!';
GRANT CONNECT ON DATABASE atlas_db TO atlas_readonly;
GRANT USAGE ON SCHEMA public TO atlas_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO atlas_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO atlas_readonly;

-- ========================================================================
-- CROSS-DATABASE PERMISSIONS (for reporting)
-- ========================================================================
-- Allow ranger_admin to read from hive_metastore for policy validation
\c hive_metastore;
GRANT USAGE ON SCHEMA public TO ranger_admin;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ranger_admin;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO ranger_admin;

-- Allow atlas_admin to read from hive_metastore for metadata import
GRANT USAGE ON SCHEMA public TO atlas_admin;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO atlas_admin;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO atlas_admin;

-- ========================================================================
-- EXTENSIONS (if needed)
-- ========================================================================
\c keycloak_db;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

\c ranger_db;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

\c atlas_db;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ========================================================================
-- PERFORMANCE SETTINGS
-- ========================================================================
-- These are applied per-database
\c keycloak_db;
ALTER SYSTEM SET work_mem = '16MB';
ALTER SYSTEM SET maintenance_work_mem = '128MB';

\c ranger_db;
ALTER SYSTEM SET work_mem = '16MB';
ALTER SYSTEM SET maintenance_work_mem = '128MB';

\c atlas_db;
ALTER SYSTEM SET work_mem = '32MB';
ALTER SYSTEM SET maintenance_work_mem = '256MB';

-- ========================================================================
-- VERIFICATION QUERIES
-- ========================================================================
-- Run these to verify setup:
-- \c keycloak_db; \dt
-- \c ranger_db; \dt
-- \c atlas_db; \dt