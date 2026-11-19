# BOC Source Simulator

The simulator generates synthetic operational data for 19 banking-style source systems. It uses Python's standard library and does not connect to real BOC services or data.

## Run locally

From PowerShell:

```powershell
Set-Location .\Data_Generation
python server.py --host 127.0.0.1 --port 8080
```

Open [http://localhost:8080](http://localhost:8080). In Docker Compose the service listens on port `8090` and writes into the shared `Lakehouse/volumes/landing` directory.

## Deliveries

- Streaming deliveries use newline-delimited JSON (NDJSON), grouped by source system and minute.
- Batch deliveries support JSON, NDJSON, and CSV.
- The default built-in sink writes to `data_lake/landing` when running locally. The Compose stack mounts `Lakehouse/volumes/landing` at `/data/landing`.
- HTTP endpoints can be configured per source system; file endpoints can write to a selected directory.
- Failed HTTP deliveries are retried. The simulator dashboard reports recent successes and failures.

The default landing-zone capacity is 5,120 MB. Change the simulator configuration or dashboard setting if more space is needed. A capacity rejection is reported as HTTP 507; check the configured limit and available disk space before retrying. Do not remove the landing directory to recover from a capacity error unless its data is intentionally disposable.

## Monitoring and safety

The dashboard and API have no authentication. Bind to localhost and do not expose them to an untrusted network. Useful local endpoints include:

- `GET /api/stats` — event, delivery, capacity, and queue counters.
- `GET /api/config` — current simulator configuration.
- `GET /api/stream?system=<id|all>` — Server-Sent Events stream.

Generated envelopes include `event_id`, `source_system`, `event_type`, `event_time`, `emitted_at`, `ingest_mode`, `schema_version`, `synthetic`, and `payload`. IDs and payloads are fictional and intended for prototype testing only.

## Data-quality controls

The UI supports event-rate and mix settings, daily patterns, and optional malformed, duplicate, or late-arriving records. These controls are useful for testing downstream quality checks; they do not represent actual BOC transaction behavior.

See the [Lakehouse guide](../Lakehouse/README.md) for the Spark landing-zone ingestion workflow.
