# BOC Data Lakehouse

A local development prototype combining a synthetic banking-data simulator, a Spark/Delta medallion pipeline, PostgreSQL marts, Trino, Superset, and governance services. It is for development and demonstrations, not production banking workloads.

## Requirements

- Docker Desktop with Linux containers and Docker Compose v2.
- PowerShell on Windows.
- **At least 7.5 GB of Docker memory available.** The full stack (core + governance + hooks) is tuned to run within a 7.45 GB Docker RAM limit with roughly 1.5 GB headroom. Close memory-heavy applications before starting. 16 GB host RAM is recommended.
- Python 3.9 or later (standard library only — no extra packages required) to run the monitoring dashboard.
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

In CMD, replace `up` with `down`, `status`, `logs`, `seed`, or `dashboard` to run the corresponding management command. `reset` is destructive and removes persistent data.

## Services

| Service | Local address | Purpose |
|---|---|---|
| **Central Dashboard** | [http://localhost:8095](http://localhost:8095) | Real-time architecture diagram, container health & RAM monitor |
| BOC simulator | [http://localhost:8090](http://localhost:8090) | Produces synthetic source data |
| Spark Master UI | [http://localhost:8080](http://localhost:8080) | Spark cluster status |
| Spark Worker UI | [http://localhost:8081](http://localhost:8081) | Worker status |
| Superset | [http://localhost:8088](http://localhost:8088) | Dashboards and analytics |
| Executive dashboard | [http://localhost:8088/superset/dashboard/boc-executive-lakehouse/](http://localhost:8088/superset/dashboard/boc-executive-lakehouse/) | Gold-mart dashboard |
| Trino | [https://localhost:8085](https://localhost:8085) | SQL over Delta and PostgreSQL |
| MinIO Console | [http://localhost:9001](http://localhost:9001) | S3-compatible object storage |
| Keycloak | [http://localhost:8182](http://localhost:8182) | Identity and SSO |
| Ranger | [http://localhost:6080](http://localhost:6080) | Authorization policies |
| Atlas | [http://localhost:21000](http://localhost:21000) | Metadata and lineage |
| Solr | [http://localhost:8983](http://localhost:8983) | Ranger audit index |
| Kafka UI | [http://localhost:8089](http://localhost:8089) | Governance broker and topics |

Browser-facing ports bind to localhost. Trino uses a self-signed development TLS certificate, so the browser may warn about the certificate.

## Central Architecture Dashboard

The dashboard is a single-page, self-contained monitoring UI that runs entirely on Python's standard library — no extra packages to install.

**Start the dashboard:**

```powershell
# From the Lakehouse directory
.\manage.ps1 dashboard

# Or start it manually (also opens the browser automatically)
python dashboard\server.py
```

```makefile
# Or via make
make dashboard
```

The server starts on port **8095** and opens your default browser automatically.

**Dashboard features:**

- **6-tier architecture topology diagram** — visual map of Ingestion → Processing → Storage → Query Engine → Analytics → Governance tiers, with clickable service cards.
- **Per-service health cards** — live health status badge, CPU %, RAM used/limit, container state, and quick-launch links for every service.
- **7.45 GB Docker RAM barometer** — colour-coded gauge (green < 70 %, amber 70–90 %, red > 90 %) that tracks total active container memory against the 7.45 GB hard limit.
- **Live container performance table** — CPU %, RAM used vs. limit, Net I/O, container state, and health check status for all containers, refreshed every 2 seconds.
- **Live log viewer** — click any service card to open a modal with its latest container logs, colour-highlighted for `ERROR` (red) and `WARN` (amber) lines, polling every 3 seconds.

The dashboard server exposes three JSON endpoints used by the UI:

| Endpoint | Description |
|---|---|
| `GET /api/status` | Aggregate health summary (counts, total RAM, uptime) |
| `GET /api/containers` | Per-container stats from `docker stats --no-stream` |
| `GET /api/logs/<name>` | Last 100 lines of container logs |

The dashboard requires Docker to be running and the Docker CLI to be on `PATH`. It is read-only and does not issue any `docker` write commands.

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
Central Dashboard (port 8095) monitors all containers in real time.
```

- The simulator writes synthetic NDJSON files to `volumes/landing`; it does not publish simulator events to Kafka.
- Spark scans settled landing files, tracks processed-file modification times in `volumes/spark-checkpoints/bronze_watermark.json`, and writes Delta data to MinIO. Empty trailing lines in NDJSON files are filtered before JSON parsing to prevent null-record ingestion.
- Bronze processes at most 600 files per run. Its scheduler timeout is 900 seconds, so a large backlog may take several runs. Check `spark-jobs` logs and `audit.ingest_log`; do not delete landing files just to clear a backlog.
- Silver standardizes and deduplicates records, masks selected identifiers, and records data-quality outcomes. Per-system overwrites use Delta `replaceWhere` to prevent cross-system partition collision.
- Gold refreshes analytical marts in PostgreSQL for Superset and Trino. Aggregations are written to Delta first, then read back for the PostgreSQL JDBC push — avoiding redundant triple aggregation execution. The dashboard bootstrap updates its own datasets, charts, and dashboard rather than deleting unrelated Superset content.
- Kafka topics are provisioned for governance and lineage integrations. They remain empty until their producers publish events.

## Memory and resource budget

The full stack is tuned to run within a **7.45 GB Docker RAM limit** (~7,628 MB). The table below shows the per-service memory ceiling applied in `docker-compose.yml` and `docker-compose-governance.yml`:

| Service | Memory limit |
|---|---|
| Spark Master | 192 MB |
| Spark Worker | 768 MB |
| Spark Jobs | 448 MB |
| Trino | 512 MB |
| Superset | 448 MB |
| Hive Metastore | 320 MB |
| Keycloak | 576 MB |
| Apache Atlas | 640 MB |
| Ranger Admin | 384 MB |
| Ranger Usersync | 80 MB |
| Solr | 256 MB |
| Kafka | 288 MB |
| ZooKeeper | 96 MB |
| Kafka UI | 112 MB |
| MinIO, PostgreSQL, and remaining services | ~2 GB combined |

**Target active total: ≤ 6.0 GB** (1.5 GB safety headroom). JVM heap flags (`-Xms`/`-Xmx`) in each service are set well below their container ceiling to leave room for JVM metaspace, native threads, and G1GC overhead. Swap is not disabled — `memswap_limit` entries have been removed to allow the OS to absorb short JVM heap spikes without OOM-killing containers.

## Common operations

Run these commands from `Lakehouse`:

```powershell
.\manage.ps1 status
.\manage.ps1 logs
.\manage.ps1 logs spark-jobs
.\manage.ps1 seed
.\manage.ps1 dashboard
.\manage.ps1 down
```

| Command | Action |
|---|---|
| `up` | Build and start all services (core + governance + hooks) |
| `down` | Stop containers, preserve data volumes |
| `status` | Show container state and health |
| `logs [service]` | Tail logs for all services or a named service |
| `seed` | Re-run repeat-safe Superset Gold dataset and dashboard provisioning |
| `dashboard` | Start the Central Architecture Dashboard on port 8095 and open the browser |
| `reset` | **Destructive.** Remove persistent volumes and `volumes/` data (prompts for confirmation) |

`seed` does not rebuild the Spark Gold tables. `down` stops containers but preserves data.

For health and detailed diagnostics:

```powershell
docker compose -f docker-compose.yml -f docker-compose-governance.yml -f docker-compose-governance.override.yml --profile hooks ps
docker compose -f docker-compose.yml -f docker-compose-governance.yml -f docker-compose-governance.override.yml --profile hooks logs --tail=100 spark-jobs
Invoke-WebRequest http://localhost:8088/health
Invoke-WebRequest http://localhost:8182/health/ready
Invoke-WebRequest http://localhost:8089
Invoke-WebRequest -SkipCertificateCheck https://localhost:8085/v1/info
# Or use the Central Dashboard for a visual real-time overview:
Invoke-WebRequest http://localhost:8095
```

## Troubleshooting

- **A service is still starting:** Check its health and logs; first startup and image downloads can take several minutes. The Central Dashboard at [http://localhost:8095](http://localhost:8095) provides a live view of all container states and logs without leaving the browser.
- **Keycloak is unhealthy during first startup:** Check `docker compose ... logs --tail=150 keycloak` for a killed Java process. Keycloak's container is capped at 576 MB; ensure Docker Desktop has at least 7.5 GB allocated and that no other memory-heavy application is competing.
- **A container exits with code 137 (OOM-killed):** An OOM-kill means a container exceeded its memory ceiling. Check the RAM barometer on the Central Dashboard. If total usage is near 100 %, stop non-essential services before restarting the failed one. Do not re-add `memswap_limit` entries — their removal was deliberate to allow short JVM GC spikes to spill to swap.
- **Dashboard (Superset) is missing charts:** Run `.\\manage.ps1 seed` and inspect Superset logs.
- **Central Dashboard shows all containers as unknown:** Confirm Docker Desktop is running and the Docker CLI (`docker`) is on your system `PATH`, then restart `python dashboard\\server.py`.
- **Charts have no data:** Confirm the Gold marts have been refreshed, then inspect Spark logs and audit rows.
- **SSO fails:** Check Keycloak readiness, the client redirect URI, and that each OIDC client secret matches between `.env` and the `boc` realm. For local callbacks, use `localhost` or `127.0.0.1` on port `8088`.
- **Realm edits do not appear:** Existing Keycloak data is persistent; update the running realm through the Keycloak Admin Console or Admin REST API. Do not delete the Keycloak volume as a shortcut.
- **Simulator returns HTTP 507:** Check the simulator `/api/stats` endpoint, available disk space, and existing landing data.
- **Docker image pull reports an authentication error:** Refresh Docker credentials with `docker logout docker.io` and `docker login`. Do not put registry credentials directly in a command.
- **Keycloak reports a missing PostgreSQL schema:** Create the schema in the existing database, preserving its data, then restart Keycloak:

  ```powershell
  docker exec lakehouse-postgres-1 psql -U boc_user -d boc_lakehouse -c "CREATE SCHEMA IF NOT EXISTS keycloak AUTHORIZATION boc_user;"
  ```

- **Solr cannot write its audit core:** Check the `solr_data` volume permissions before changing anything. Do not use `docker compose down -v` to fix routine service failures. Solr authentication is intentionally open (`blockUnknown: false`) in this development profile so that Ranger and Atlas can connect without credentials.
- **Ranger Admin logs show `Failed to resolve 'ranger'`:** Ranger's init scripts resolve the hostname `ranger` (not the container name `boc-ranger-admin`). The `hostname: ranger` directive and network aliases in `docker-compose-governance.yml` fix this automatically; if you override those values, restore them.
- **Trino fails with `Query exceeded memory limits`:** Trino's heap is capped at 320 MB (`-Xmx320m`). Keep queries small or add a `LIMIT` clause. Do not change `G1HeapRegionSize` — the override was removed because it caused humongous-allocation warnings at this heap size.

The prototype uses single-node services and development-grade authentication/TLS defaults. It does not provide production high availability, secret rotation, public ingress, or guaranteed end-to-end lineage.
