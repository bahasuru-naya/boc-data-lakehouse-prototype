# BOC Data Lakehouse Prototype

This repository contains a synthetic banking-data simulator and a Docker-based medallion lakehouse. All generated records are synthetic; this project is not connected to Bank of Ceylon production systems.

## Start the prototype

Run this single command in PowerShell from the repository root:

```powershell
.\Lakehouse\manage.ps1 up
```

To start from **Command Prompt (CMD)** at the repository root, run:

```cmd
powershell.exe -NoProfile -ExecutionPolicy Bypass -File ".\Lakehouse\manage.ps1" up
```

This builds and starts the complete stack, including Keycloak sign-in, Trino OAuth, Kafka UI, and governance services. Full setup, credentials, data flow, and operations are documented in [Lakehouse/README.md](./Lakehouse/README.md). Compose reads configuration from `Lakehouse/.env`; keep that file private and do not commit credentials.

The simulator writes files to `Lakehouse/volumes/landing`. Existing landing data and service state are preserved by normal starts and stops. `.\manage.ps1 reset` deletes persistent volume data; use it only when you intentionally want a clean reset.

## Local interfaces

| Service | URL | Notes |
|---|---|---|
| BOC source simulator | [http://localhost:8090](http://localhost:8090) | Synthetic event generator |
| Superset | [http://localhost:8088](http://localhost:8088) | Sign in with Keycloak |
| Executive dashboard | [http://localhost:8088/superset/dashboard/boc-executive-lakehouse/](http://localhost:8088/superset/dashboard/boc-executive-lakehouse/) | Published dashboard with 10 charts |
| Trino | [https://localhost:8085](https://localhost:8085) | OAuth via Keycloak; development TLS certificate is self-signed |
| Kafka UI | [http://localhost:8089](http://localhost:8089) | Broker/topic monitor; seeded topics may be empty until producers publish |
| Keycloak | [http://localhost:8082](http://localhost:8082) | Identity and sign-in |
| Spark Master UI | [http://localhost:8080](http://localhost:8080) | Job and worker status |
| MinIO Console | [http://localhost:9001](http://localhost:9001) | Local object storage |

Credentials are supplied through `Lakehouse/.env` and Keycloak's realm configuration. Do not rely on credentials copied into old documentation.

## Data flow

The simulator writes stream and batch deliveries into the landing directory. Spark ingests settled NDJSON files into Bronze Delta, applies standardization and masking in Silver, and refreshes Gold marts in PostgreSQL. Superset's dashboard uses those Gold marts. Kafka is used for governance and lineage events; simulator events currently go to the landing files, not directly to Kafka.

## Documentation

- [Lakehouse setup, data flow, and operations](./Lakehouse/README.md)
- [Simulator details and delivery formats](./Data_Generation/README.md)
