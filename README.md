# Bank of Ceylon (BOC) Data Lakehouse & Simulation Prototype

This workspace contains the complete end-to-end prototype for the **Bank of Ceylon (BOC) Data Lakehouse**, combining a synthetic multi-system banking transaction simulator with an enterprise three-tier **Medallion Data Lakehouse (Bronze → Silver → Gold)**.

---

## Workspace Structure

```
d:\Myfiles\Bahasuru\BOC\Projects\Prototype\
├── Data_Generation/           # Multi-system synthetic banking event generator & simulator
│   ├── server.py              # Pure Python HTTP streaming and batch generator server
│   ├── static/                # Live simulator web dashboard UI
│   └── README.md              # Detailed simulator documentation & configuration knobs
│
└── Lakehouse/                 # Production-pattern Data Lakehouse prototype
    ├── docker-compose.yml     # Complete 9-service Docker stack with memory caps
    ├── manage.ps1             # PowerShell lifecycle CLI (up, down, status, logs, reset)
    ├── .env                   # Environment secrets and credentials configuration
    ├── governance/            # Governance artifacts (Sensitivity, Contracts, RBAC, Retention)
    ├── spark/                 # Spark jobs (Bronze, Silver, Gold, Scheduler, Governance)
    ├── trino/                 # Trino configuration and catalog connectors (Delta, Postgres)
    ├── superset/              # Apache Superset configuration and dashboard bootstrap scripts
    └── README.md              # In-depth Lakehouse documentation, credentials, and query guide
```

---

## Quick Start Guide

### 1. Launch the Lakehouse Stack
Open a PowerShell terminal and run:
```powershell
cd d:\Myfiles\Bahasuru\BOC\Projects\Prototype\Lakehouse
.\manage.ps1 up
```

### 2. Verify Stack Status & RAM Usage
```powershell
.\manage.ps1 status
```
*Total RAM consumption across all 9 Docker containers is **~3.3 GiB**, designed to run comfortably on a **16 GB RAM PC**.*

---

## Key Web Portals & Credentials

| Service | URL | Default Credentials | Purpose |
|---|---|---|---|
| **Apache Superset** | [http://localhost:8088](http://localhost:8088) | `admin` / `admin` | Executive Lakehouse Dashboard (12 Visual Charts) |
| **Trino Web UI** | [http://localhost:8085](http://localhost:8085) | `trino_user` (no pass) | Distributed SQL Query Engine (Delta + Postgres) |
| **BOC Simulator** | [http://localhost:8090](http://localhost:8090) | *No auth* | Real-time generator controls (16 source systems) |
| **MinIO Console** | [http://localhost:9001](http://localhost:9001) | `minioadmin` / `MinioLake2026!` | S3 Object Store UI (`boclakehouse` bucket) |
| **Spark Master UI** | [http://localhost:8080](http://localhost:8080) | *No auth* | Spark cluster status & job execution history |

---

## Direct Dashboard Link
Access the pre-configured, published executive dashboard directly at:
👉 **[http://localhost:8088/superset/dashboard/boc-executive-lakehouse/](http://localhost:8088/superset/dashboard/boc-executive-lakehouse/)**
*(Username: `admin`, Password: `admin`)*

---

For in-depth architectural details, data governance specifications, and troubleshooting steps, please refer to:
* [Lakehouse/README.md](file:///d:/Myfiles/Bahasuru/BOC/Projects/Prototype/Lakehouse/README.md)
* [Data_Generation/README.md](file:///d:/Myfiles/Bahasuru/BOC/Projects/Prototype/Data_Generation/README.md)
