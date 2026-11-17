# Bank of Ceylon (BOC) Data Lakehouse Prototype

A production-pattern, real-like enterprise Data Lakehouse built on top of the **Bank of Ceylon (BOC)** synthetic banking data generator. Implements a three-tier **Medallion Architecture (Bronze → Silver → Gold)** using **MinIO (S3)**, **Delta Lake**, **Apache Spark 3.5**, **Apache Hive Metastore**, **PostgreSQL 15**, **Trino 435**, and **Apache Superset 3.1**.

Engineered specifically with **strict resource caps (~3.3 GB actual RAM consumption)** to run safely and smoothly on a **16 GB RAM PC** without exhausting host operating system resources or causing swap thrashing.

---

## 1. High-Level Architecture

```
                                      BOC SIMULATOR
                               (Port 8090 / ~40 EPS Live)
                         [16 Banking Systems streaming NDJSON]
                                          │
                                          ▼
                                LANDING ZONE (Buffer)
                         /volumes/landing/{system}/{stream|batch}/
                                          │
                  ┌───────────────────────┴────────────────────────┐
                  │ SPARK INGESTION PIPELINE (Scheduler)           │
                  │                                                │
                  │  1. Bronze Ingest (every 90s)                  │
                  │     └─► s3a://boclakehouse/bronze/ (Delta)     │
                  │                                                │
                  │  2. Silver Clean & Mask (every 10m)            │
                  │     └─► s3a://boclakehouse/silver/ (Delta)     │
                  │     └─► Salted SHA-256 Masking & DQ Tagging    │
                  │                                                │
                  │  3. Gold Aggregations (every 20m)              │
                  │     ├─► s3a://boclakehouse/gold/ (Delta)       │
                  │     └─► PostgreSQL gold.* (High-speed Mart)    │
                  │                                                │
                  │  4. Data Governance & Retention (Daily 02:00)  │
                  │     └─► Pruning & VACUUM across layers         │
                  └───────────────────────┬────────────────────────┘
                                          │
                    ┌─────────────────────┴─────────────────────┐
                    ▼                                           ▼
            TRINO SQL ENGINE                             APACHE SUPERSET
         (Port 8085 / Federated)                     (Port 8088 / Dashboards)
         Delta Lake + PostgreSQL                     Executive Visual Analytics
```

---

## 2. Live Service Endpoints & Credentials

All web user interfaces are securely bound to `127.0.0.1` (localhost):

| Service | Port | Local URL | Credentials | Purpose |
|---|---|---|---|---|
| **Apache Superset** | 8088 | [http://localhost:8088](http://localhost:8088) | `admin` / `admin` | Executive Business Intelligence & KPI Dashboards |
| **Trino Query Engine** | 8085 | [http://localhost:8085](http://localhost:8085) | `trino_user` (no password) | Distributed SQL Query Engine (Delta + PostgreSQL) |
| **BOC Simulator** | 8090 | [http://localhost:8090](http://localhost:8090) | *No auth (Open UI)* | 16-System Synthetic Event Generator & Controls |
| **MinIO Console** | 9001 | [http://localhost:9001](http://localhost:9001) | `minioadmin` / `MinioLake2026!` | S3 Object Storage UI (`boclakehouse` bucket) |
| **MinIO S3 API** | 9000 | `http://localhost:9000` | Same as MinIO | S3A endpoint for Spark, Delta Lake, and Trino |
| **Spark Master UI** | 8080 | [http://localhost:8080](http://localhost:8080) | *No auth (Open UI)* | Spark Cluster Manager & Job Execution History |
| **Spark Worker UI** | 8081 | [http://localhost:8081](http://localhost:8081) | *No auth (Open UI)* | Worker Metrics (2 CPU cores, 2048 MB heap) |
| **Hive Metastore** | 9083 | `thrift://localhost:9083` | Service-to-service | Thrift Table Metadata Catalog (PostgreSQL-backed) |
| **PostgreSQL** | 5432 | `localhost:5432` (internal) | `boc_user` / `BocLake2026!` | Metastore DB, Gold Marts, and Audit Trails |

---

## 3. Real-Time Resource Profile (16 GB PC Safe)

Every container runs with strict hard limits enforced in `docker-compose.yml`. Live verified memory usage across all 9 running containers is **~3.3 GiB total**:

```
CONTAINER                    CPU %     RAM USAGE / LIMIT   RAM %      ROLE
lakehouse-trino-1            4.9%      1.05 GiB / 1.5 GiB  70.3%      Federated Query Engine
lakehouse-spark-worker-1     0.0%      668 MiB / 2.5 GiB   26.1%      Spark Worker (2 cores, 2GB heap)
lakehouse-spark-jobs-1       0.0%      495 MiB / 1.5 GiB   32.2%      Job Scheduler & Microbatches
lakehouse-superset-1         3.5%      439 MiB / 512 MiB   85.7%      Web UI & Visual BI Server
lakehouse-hive-metastore-1   0.1%      233 MiB / 512 MiB   45.5%      Hive Metastore Thrift Service
lakehouse-spark-master-1     0.1%      228 MiB / 512 MiB   44.4%      Standalone Cluster Coordinator
lakehouse-minio-1            0.0%      181 MiB / 512 MiB   35.3%      MinIO S3 Object Store
lakehouse-postgres-1         0.0%      62 MiB / 512 MiB    12.1%      PostgreSQL 15 Database
lakehouse-boc-simulator-1    6.2%      50 MiB / 256 MiB    19.7%      Synthetic Stream Generator
-----------------------------------------------------------------------------------------
TOTAL                                  ~3.3 GiB / 7.9 GiB  (Well below host 16 GB ceiling)
```

---

## 4. Medallion Data Lakehouse Layers

### 🥉 Bronze Tier (`s3a://boclakehouse/bronze/`)
* **Format:** Delta Lake partitioned by `[source_system, dt]`
* **Ingestion:** Micro-batch reader scans `/data/landing` every 90 seconds. Tracks ingested files via watermark checkpoints.
* **Content:** Complete verbatim raw event envelope (`event_id`, `source_system`, `event_type`, `event_time`, `emitted_at`, `payload` as JSON string).

### 🥈 Silver Tier (`s3a://boclakehouse/silver/`)
* **Format:** Delta Lake partitioned by `[source_system, dt]`
* **Processing:** Runs every 10 minutes. Deduplicates on `event_id`.
* **Security & Governance:** Applies deterministic keyed **SHA-256 masking** on `customer_id`, `nic`, `card_token`, `mobile`, `account_no`.
* **Data Quality Tagging:** Tags records with `_dq_flag` (`OK`, `MALFORMED`, `LATE_ARRIVAL`, `NEGATIVE_AMOUNT`) and logs violation statistics to PostgreSQL `audit.dq_violations`.

### 🥇 Gold Tier (`s3a://boclakehouse/gold/` & PostgreSQL `gold.*`)
* **Format:** Dual-written to Delta Lake and relational PostgreSQL tables for sub-second dashboard performance.
* **Refresh:** Micro-batches run every 20 minutes.
* **10 Analytical Marts Available:**
  1. `gold.customer_360` — Unified 360-degree customer profile (segments, KYC, risk rating, accounts, loan balances).
  2. `gold.lending_portfolio` — Loan balances by product, IFRS-9 stages (Stage 1, 2, 3), and DPD delinquency buckets.
  3. `gold.remittance_inflows` — Foreign currency remittances by sender country corridors (UAE, Qatar, Kuwait, Saudi, UK).
  4. `gold.card_auth_summary` — Auth request counts, approved counts, approval rates, and amounts by card network.
  5. `gold.channel_usage_daily` — BOC Flex mobile and Internet banking sessions, unique users, and failure rates.
  6. `gold.fraud_alert_dashboard` — Real-time AML alerts, escalated cases, STR filings, and severity tiers.
  7. `gold.interbank_net_positions` — CEFTS multilateral net settlement balances across local commercial banks.
  8. `gold.fx_rates_latest` — Treasury live currency exchange rates (USD, EUR, GBP, JPY) vs. LKR benchmark.
  9. `gold.atm_health_snapshot` — Real-time ATM cassette cash levels, operational state, and branch codes.
  10. `gold.txn_volume_hourly` — Hourly volume and amounts across Core Banking, Teller, and Digital Channels.

---

## 5. Apache Superset Executive Dashboard

The prototype includes a pre-configured, published **Executive Lakehouse Dashboard** with **12 visual charts**:

* **Direct Dashboard URL:** [http://localhost:8088/superset/dashboard/boc-executive-lakehouse/](http://localhost:8088/superset/dashboard/boc-executive-lakehouse/)
* **Credentials:** `admin` / `admin`

### Visual Layout Breakdown:
* **Row 1 (Executive KPIs):**
  * `Total Customers (360)` — Active customer count (`big_number_total`).
  * `Total Lending Portfolio Balance` — Total outstanding credit exposure in LKR (`big_number_total`).
  * `Total Inward Remittances (LKR)` — Foreign remittances received in LKR (`big_number_total`).
* **Row 2 (Proportional Breakdowns - Donut / Pie Charts):**
  * `Customer Segmentation Breakdown` — Percentage distribution across Retail, SME, Corporate, Affluent (`pie`).
  * `Remittance Inflows by Source Country` — Corridor contributions from UAE, Qatar, Kuwait, Saudi Arabia, UK (`pie`).
* **Row 3 (Portfolio & Channel Activity - Bar Charts):**
  * `Lending Portfolio by Loan Product` — Balances by Housing, Vehicle Lease, SME, and Agri loans (`dist_bar`).
  * `Digital Channel Usage (BOC Flex / SmartWeb)` — User sessions across Fund Transfers, QR Pay, and Bill Payments (`dist_bar`).
* **Row 4 (Card Networks & Risk Surveillance - Bar Charts):**
  * `Card Authorization Volume & Approvals` — Requests vs. approvals for Visa, Mastercard, LankaPay (`dist_bar`).
  * `AML & Financial Crime Alerts by Severity` — Monitored rule alerts grouped by Critical, High, Medium, Low (`dist_bar`).
* **Row 5 (Interbank Liquidity & Treasury Markets):**
  * `CEFTS Interbank Net Settlement Positions` — Net multilateral settlement balances per counterparty bank (`dist_bar`).
  * `Treasury Live FX Exchange Rates vs LKR` — Buy, Sell, and Mid rates with source benchmarks (`table`).
* **Row 6 (Terminal Fleet Management):**
  * `ATM Terminal Fleet Health & Cash Replenishment` — Terminal state, cassette cash levels, and replenishment alerts (`table`).

---

## 6. Trino Federated Querying (Delta Lake + PostgreSQL)

Trino connects directly to MinIO Delta Lake (`delta.*`) and PostgreSQL analytical marts (`postgresql.*`).

* **Trino Web UI:** [http://localhost:8085](http://localhost:8085) (Username: `trino_user`)
* **Interactive CLI:**
  ```bash
  docker exec -it lakehouse-trino-1 trino --catalog delta --schema default
  ```

### Sample Cross-Catalog Queries:

```sql
-- 1. Query Silver Delta Lake (masked PII events)
SELECT source_system, event_type, masked_customer_id, amount_lkr, _dq_flag
FROM delta.default.silver
WHERE dt = CURRENT_DATE
LIMIT 10;

-- 2. Query Gold Analytical Mart in PostgreSQL
SELECT segment, count(*) AS total_customers, sum(loan_count) AS active_loans
FROM postgresql.gold.customer_360
GROUP BY segment
ORDER BY total_customers DESC;

-- 3. Federated Cross-Catalog Query (Joining Delta Silver with Postgres Gold)
SELECT s.source_system, s.event_type, g.segment, g.district
FROM delta.default.silver s
JOIN postgresql.gold.customer_360 g 
  ON s.masked_customer_id = g.masked_customer_id
LIMIT 10;
```

---

## 7. Data Governance & Security Implementation

1. **Regulatory Alignment:** Designed for compliance with the **Sri Lanka Personal Data Protection Act (PDPA) No. 9 of 2022** and **CBSL Technology Risk Guidelines**.
2. **Data Sensitivity Classifications:** Defined in `governance/sensitivity_labels.yaml` across 6 levels (`PII_DIRECT`, `PII_QUASI`, `FINANCIAL`, `INTERNAL`, `AUDIT`, `PUBLIC`).
3. **Cryptographic PII Protection:** Salted SHA-256 masking applied deterministically in Silver. Allows joins on masked IDs while preventing re-identification of NIC, mobile, or name.
4. **Data Contracts:** Enforced for all 16 systems in `governance/data_contracts.yaml`. Schema checks and value constraints (`amount > 0`, enum checks) isolate bad data.
5. **Role-Based Access Control (RBAC):** Configured in `trino/access-control/rules.json`:
   - `admin`: Full privileges across all catalogs.
   - `data_engineer`: Read/write on Delta and PostgreSQL.
   - `risk_officer`: Read-only on Silver AML tables and Gold marts.
   - `analyst`: Read-only on Gold marts only; blocked from Bronze/Silver; direct PII columns suppressed.
6. **Automated Lifecycle & Retention:** Enforced by `Lakehouse/spark/jobs/governance.py`:
   - Landing zone NDJSON files pruned after **24 hours**.
   - Bronze Delta retained for **7 days** (`Delta VACUUM`).
   - Silver Delta retained for **30 days** (`Delta VACUUM`).
   - Gold analytical marts retained for **90 days**.
7. **Network Isolation:** Dual Docker network topology. The `boc-internal` network is marked `internal: true`, shielding PostgreSQL, MinIO S3 API, and Hive Metastore from outside network access.

---

## 8. Management & Operations

A helper script is provided at `Lakehouse/manage.ps1`:

```powershell
cd d:\Myfiles\Bahasuru\BOC\Projects\Prototype\Lakehouse

# Check status and live container memory consumption
.\manage.ps1 status

# View live scheduler logs
.\manage.ps1 logs spark-jobs

# View Superset logs
.\manage.ps1 logs superset

# Stop the stack
.\manage.ps1 down

# Start the stack
.\manage.ps1 up

# Clean reset of all storage and volume data
.\manage.ps1 reset
```

---

## 9. Verification & Health Summary

* **Simulator:** 375,000+ events emitted, 0 drops, 0 fails (~41.4 EPS).
* **Bronze Delta:** Continuous ingestion from landing zone into `s3a://boclakehouse/bronze/`.
* **Silver Delta:** 332,000+ standardized, deduplicated, and PII-masked records in `s3a://boclakehouse/silver/`.
* **Gold Analytical Marts:** 10 marts fully populated in PostgreSQL `gold.*`.
* **Trino:** Successfully executing federated queries across `delta` and `postgresql` catalogs.
* **Apache Superset:** Healthy on port 8088 with 12 published visual charts.
* **Scheduler Execution Lock:** Thread-safe job scheduling prevents Spark standalone queue collisions on single-worker environments.
