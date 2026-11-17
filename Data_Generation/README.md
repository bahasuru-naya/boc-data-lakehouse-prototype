# BOC Source Simulator (synthetic data only)

Generates fake, BOC-style operational data from 19 source systems, streams it in real time and uploads scheduled batches to
per-system endpoints. A dashboard configures everything. Python 3.9+ standard library only; no installs.

    cd boc_sim
    python3 server.py                # http://127.0.0.1:8080
    python3 server.py --port 9000 --lake /data/lake --host 0.0.0.0

## What it simulates (see "Source catalogue" tab for evidence per system)
Core banking (ICBS / Fiserv Signature), Teller, BOC Flex mobile, Internet banking, C Flex Corporate, ATM/CDM/CRM, Cards,
IPG, BOC Connect agents, Interbank (CEFTS/LankaQR/RTGS/SLIPS), Treasury (Finacle), Trade finance & remittances, Lending,
Fraud/AML, CRM/KYC, 1975 contact centre, Digi centres/kiosks, GL/Finance (batch-first), Infra/security logs.

## Data contract
Every record is an envelope:
`event_id, source_system, event_type, event_time, emitted_at, ingest_mode (stream|batch), schema_version, synthetic:true, payload{...}`
Customers, accounts, cards, ATMs, agents and merchants come from one shared synthetic population, so IDs join across systems
(e.g. `customer_id`, `account_no`, `card_token`). Core-banking postings maintain running balances.

## Delivery
* Streaming: NDJSON micro-batches via HTTP POST (flush every N ms or max records). Also live via `GET /api/stream?system=<id|all>` (SSE).
* Batch: scheduled (interval or daily at HH:MM Colombo time) or "Run now"; json / ndjson / csv.
* Headers sent: `X-BOC-Source`, `X-BOC-Mode`, `X-BOC-Dataset`, `X-BOC-Records`, `X-BOC-Format` (+ your auth header).
* Endpoint type `http` (any URL, per system, separate batch URL optional) or `file` (write to a folder).
* Default endpoint is the built-in sink `/sink/<system>` writing a Hive-partitioned landing zone:
  `data_lake/landing/<system>/stream/dt=YYYY-MM-DD/hh=HH/mmMM.ndjson`
  `data_lake/landing/<system>/batch/<dataset>/dt=.../hh=.../<dataset>-<ts>.<ext>`
* Retries 3x with backoff; a failing endpoint shows in the dashboard. Landing zone has a size cap (default 500 MB).

## Realism / testing knobs
Per-system event mix weights, rate, daily pattern (Colombo time, month-end spike), and injectable data-quality faults:
malformed fields, duplicates (same `event_id`), late-arriving events (`event_time` older than `emitted_at`).

## Caveats
* Real BOC internals are not public. System list is from public sources; payload schemas are realistic approximations.
* The dashboard has no authentication and binds to localhost by default. Do not expose it publicly.
* Brand names (billers, merchants, other banks) are descriptive labels only; all people, NICs, accounts and cards are random.
