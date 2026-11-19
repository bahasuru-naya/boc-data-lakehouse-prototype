# BOC Data Lakehouse

A local development prototype combining a synthetic banking-data simulator, a Spark/Delta medallion pipeline, PostgreSQL marts, Trino, Superset, and governance services. It is for development and demonstrations, not production banking workloads.

## Requirements

- Docker Desktop with Linux containers and Docker Compose v2.
- PowerShell on Windows.
- About 8 GB of available memory; 16 GB is recommended for the full stack.
- A local `Lakehouse/.env` file. It is ignored by Git and must stay private. The stack uses it for service passwords, encryption keys, and OAuth client secrets.

## Start the entire project

From the repository root, run this single command in PowerShell:

```powershell
.\Lakehouse\manage.ps1 up
```

To start it from **Command Prompt (CMD)** at the repository root, run:

```cmd
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\Lakehouse\manage.ps1" up
```

This builds and starts the core, governance, and lineage-hook services, including Keycloak, Ranger, Atlas, Kafka, and Kafka UI. On first run, Docker must download images and build local images; allow several minutes for all health checks to pass.

From the `Lakehouse` directory, the equivalent commands are:

```powershell
.\manage.ps1 up
```

```cmd
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\manage.ps1" up
```

In CMD, replace `up` with `down`, `status`, `logs`, or `seed` to run the corresponding management command. `reset` is destructive and removes persistent data.

## Services

| Service | Local address | Purpose |
|---|---|---|
| BOC simulator | [http://localhost:8090](http://localhost:8090) | Produces synthetic source data |
| Spark Master UI | [http://localhost:8080](http://localhost:8080) | Spark cluster status |
| Spark Worker UI | [http://localhost:8081](http://localhost:8081) | Worker status |
| Superset | [http://localhost:8088](http://localhost:8088) | Dashboards and analytics |
| Executive dashboard | [http://localhost:8088/superset/dashboard/boc-executive-lakehouse/](http://localhost:8088/superset/dashboard/boc-executive-lakehouse/) | Gold-mart dashboard |
| Trino | [https://localhost:8085](https://localhost:8085) | SQL over Delta and PostgreSQL |
| MinIO Console | [http://localhost:9001](http://localhost:9001) | S3-compatible object storage |
| Keycloak | [http://localhost:8082](http://localhost:8082) | Identity and SSO |
| Ranger | [http://localhost:6080](http://localhost:6080) | Authorization policies |
| Atlas | [http://localhost:21000](http://localhost:21000) | Metadata and lineage |
| Solr | [http://localhost:8983](http://localhost:8983) | Ranger audit index |
| Kafka UI | [http://localhost:8089](http://localhost:8089) | Governance broker and topics |

Browser-facing ports bind to localhost. Trino uses a self-signed development TLS certificate, so the browser may warn about the certificate.

## Accounts and secrets

Passwords and client secrets are deliberately not copied into this README. Use the values in the private, Git-ignored `Lakehouse/.env` file on your machine; never commit or share that file. The variables used by the services are:

| System/account | Username or identity | Secret variable in `.env` |
|---|---|---|
| PostgreSQL | `POSTGRES_USER` | `POSTGRES_PASSWORD` |
| MinIO | `MINIO_ROOT_USER` | `MINIO_ROOT_PASSWORD` |
| Keycloak administrator | `KEYCLOAK_ADMIN` | `KEYCLOAK_ADMIN_PASSWORD` |
| Keycloak `boc` realm users | Demo users imported from `keycloak/realm-export.json` | Managed in the local Keycloak realm |
| Ranger administrator | `admin` | `RANGER_ADMIN_PASSWORD` |
| Atlas administrator | `admin` | `ATLAS_ADMIN_PASSWORD` |
| Superset local bootstrap | `admin` | `SUPERSET_ADMIN_PASSWORD` (optional; Keycloak SSO is the normal sign-in) |
| Ranger OIDC client | `ranger` | `RANGER_SSO_CLIENT_SECRET` |
| Ranger user-sync OIDC client | `ranger-usersync` | `RANGER_USERSYNC_SECRET` |
| Atlas OIDC client | `atlas` | `ATLAS_SSO_CLIENT_SECRET` |
| Superset OIDC client | `superset` | `SUPERSET_OIDC_CLIENT_SECRET` |
| Trino OIDC client | `trino` | `TRINO_OIDC_CLIENT_SECRET` |
| Superset signing key | — | `SUPERSET_SECRET_KEY` |
| PII masking key | — | `PII_MASK_KEY` |

Superset and Trino use Keycloak SSO/OAuth in this full-stack setup. The `boc` realm includes local demo accounts for `admin`, `data_engineer`, `analyst`, `risk_officer`, `data_steward`, and `auditor`; their passwords are managed in the local Keycloak realm, not this README. The optional Superset local bootstrap account is not the normal sign-in. The imported Keycloak realm is applied when its data directory is first initialized; changing the realm export does not overwrite an existing realm. If credentials or client secrets are rotated, update the matching realm client and `.env` value together.

These are development services and credentials only. Do not expose the stack publicly or reuse its credentials in production.

## Data flow and components

```text
BOC simulator -> Lakehouse/volumes/landing -> Spark Bronze -> Silver -> Gold
                                                                |
                                                                +-> PostgreSQL marts -> Superset
MinIO stores Delta data; Trino queries Delta and PostgreSQL catalogs.
Atlas/Ranger/Keycloak/Kafka provide governance and identity integrations.
```

- The simulator writes synthetic NDJSON files to `volumes/landing`; it does not publish simulator events to Kafka.
- Spark scans settled landing files, tracks processed-file modification times in `volumes/spark-checkpoints/bronze_watermark.json`, and writes Delta data to MinIO.
- Bronze processes at most 600 files per run. Its scheduler timeout is 900 seconds, so a large backlog may take several runs. Check `spark-jobs` logs and `audit.ingest_log`; do not delete landing files just to clear a backlog.
- Silver standardizes and deduplicates records, masks selected identifiers, and records data-quality outcomes.
- Gold refreshes analytical marts in PostgreSQL for Superset and Trino. The dashboard bootstrap updates its own datasets, charts, and dashboard rather than deleting unrelated Superset content.
- Kafka topics are provisioned for governance and lineage integrations. They remain empty until their producers publish events.

## Common operations

Run these commands from `Lakehouse`:

```powershell
.\manage.ps1 status
.\manage.ps1 logs
.\manage.ps1 logs spark-jobs
.\manage.ps1 seed
.\manage.ps1 down
```

`seed` re-runs repeat-safe Superset Gold dataset and dashboard metadata provisioning; it does not rebuild the Spark Gold tables. `down` stops containers but preserves data. `reset` is destructive: it removes persistent container volumes and local `volumes` data, and asks for confirmation before proceeding.

For health and detailed diagnostics:

```powershell
docker compose -f docker-compose.yml -f docker-compose-governance.yml -f docker-compose-governance.override.yml --profile hooks ps
docker compose -f docker-compose.yml -f docker-compose-governance.yml -f docker-compose-governance.override.yml --profile hooks logs --tail=100 spark-jobs
Invoke-WebRequest http://localhost:8088/health
Invoke-WebRequest http://localhost:8082/health/ready
Invoke-WebRequest http://localhost:8089
Invoke-WebRequest -SkipCertificateCheck https://localhost:8085/v1/info
```

## Troubleshooting

- **A service is still starting:** Check its health and logs; first startup and image downloads can take several minutes.
- **Keycloak is unhealthy during first startup:** Check `docker compose ... logs --tail=150 keycloak` for a killed Java process. The development profile reserves up to 768 MB for Keycloak; close other memory-heavy applications and ensure Docker Desktop has enough available memory before retrying.
- **Dashboard missing:** Run `.\manage.ps1 seed` and inspect Superset logs.
- **Charts have no data:** Confirm the Gold marts have been refreshed, then inspect Spark logs and audit rows.
- **SSO fails:** Check Keycloak readiness, the client redirect URI, and that each OIDC client secret matches between `.env` and the `boc` realm. For local callbacks, use `localhost` or `127.0.0.1` on port `8088`.
- **Realm edits do not appear:** Existing Keycloak data is persistent; update the running realm through the Keycloak Admin Console or Admin REST API. Do not delete the Keycloak volume as a shortcut.
- **Simulator returns HTTP 507:** Check the simulator `/api/stats` endpoint, available disk space, and existing landing data.
- **Docker image pull reports an authentication error:** Refresh Docker credentials with `docker logout docker.io` and `docker login`. Do not put registry credentials directly in a command.
- **Keycloak reports a missing PostgreSQL schema:** Create the schema in the existing database, preserving its data, then restart Keycloak:

  ```powershell
  docker exec lakehouse-postgres-1 psql -U boc_user -d boc_lakehouse -c "CREATE SCHEMA IF NOT EXISTS keycloak AUTHORIZATION boc_user;"
  ```

- **Solr cannot write its audit core:** Check the `solr_data` volume permissions before changing anything. Do not use `docker compose down -v` to fix routine service failures.

The prototype uses single-node services and development-grade authentication/TLS defaults. It does not provide production high availability, secret rotation, public ingress, or guaranteed end-to-end lineage.
