-- Governance database roles and grants.
-- The official Postgres image runs init scripts as POSTGRES_USER; use psql
-- conditional blocks so this remains safe on a fresh or partially initialized volume.

DO $bootstrap$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ranger_admin') THEN
        CREATE ROLE ranger_admin LOGIN PASSWORD 'RangerAdmin2026!';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'ranger_audit') THEN
        CREATE ROLE ranger_audit LOGIN PASSWORD 'RangerAudit2026!';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'atlas_admin') THEN
        CREATE ROLE atlas_admin LOGIN PASSWORD 'AtlasAdmin2026!';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'atlas_readonly') THEN
        CREATE ROLE atlas_readonly LOGIN PASSWORD 'AtlasReadOnly2026!';
    END IF;
END
$bootstrap$;

-- Keycloak, Ranger, and Atlas use these databases as defined in Compose.
SELECT 'CREATE DATABASE ranger_db OWNER ranger_admin'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'ranger_db')\gexec
SELECT 'CREATE DATABASE atlas_db OWNER atlas_admin'
WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'atlas_db')\gexec

GRANT ALL PRIVILEGES ON DATABASE boc_lakehouse TO boc_user;
GRANT USAGE, CREATE ON SCHEMA public TO boc_user;
GRANT ALL PRIVILEGES ON DATABASE ranger_db TO ranger_admin;
GRANT ALL PRIVILEGES ON DATABASE atlas_db TO atlas_admin;
GRANT CONNECT ON DATABASE ranger_db TO ranger_audit;
GRANT CONNECT ON DATABASE atlas_db TO atlas_readonly;

\c boc_lakehouse
CREATE SCHEMA IF NOT EXISTS keycloak AUTHORIZATION boc_user;
GRANT ALL ON SCHEMA keycloak TO boc_user;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;

\c ranger_db
GRANT ALL ON SCHEMA public TO ranger_admin;
ALTER DEFAULT PRIVILEGES FOR ROLE ranger_admin IN SCHEMA public GRANT ALL ON TABLES TO ranger_admin;
ALTER DEFAULT PRIVILEGES FOR ROLE ranger_admin IN SCHEMA public GRANT ALL ON SEQUENCES TO ranger_admin;
GRANT USAGE ON SCHEMA public TO ranger_audit;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO ranger_audit;
ALTER DEFAULT PRIVILEGES FOR ROLE ranger_admin IN SCHEMA public GRANT SELECT ON TABLES TO ranger_audit;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;

\c atlas_db
GRANT ALL ON SCHEMA public TO atlas_admin;
ALTER DEFAULT PRIVILEGES FOR ROLE atlas_admin IN SCHEMA public GRANT ALL ON TABLES TO atlas_admin;
ALTER DEFAULT PRIVILEGES FOR ROLE atlas_admin IN SCHEMA public GRANT ALL ON SEQUENCES TO atlas_admin;
GRANT USAGE ON SCHEMA public TO atlas_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO atlas_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE atlas_admin IN SCHEMA public GRANT SELECT ON TABLES TO atlas_readonly;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";
CREATE EXTENSION IF NOT EXISTS pgcrypto;
