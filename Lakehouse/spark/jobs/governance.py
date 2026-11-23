"""
BOC Data Lakehouse – Governance & Retention Enforcement
Enforces retention policies:
  - Cleans landing zone NDJSON files older than 24 hours
  - Purges audit tables older than 30 days
  - Prunes Gold records older than 90 days
  - Summarizes Data Quality violation health report
"""

import os
import sys
import time
import json
import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s – %(message)s",
)
log = logging.getLogger("governance")

try:
    import psycopg2
except ImportError:
    psycopg2 = None
    log.warning("psycopg2 not available – database maintenance skipped")

LANDING_DIR = os.environ.get("LANDING_DIR", "/data/landing")
WATERMARK_FILE = os.environ.get("BRONZE_WATERMARK", "/state/bronze_watermark.json")
PG_HOST     = os.environ.get("POSTGRES_HOST", "postgres")
PG_PORT     = int(os.environ.get("POSTGRES_PORT", "5432"))
PG_DB       = os.environ.get("POSTGRES_DB", "boc_lakehouse")
PG_USER     = os.environ.get("POSTGRES_USER", "boc_user")
PG_PASS     = os.environ.get("POSTGRES_PASSWORD", "BocLake2026!")


def prune_landing_zone(max_age_hours=24):
    """Delete old NDJSON files only after Bronze recorded their ingestion."""
    if not os.path.isdir(LANDING_DIR):
        log.info("Landing directory %s does not exist yet.", LANDING_DIR)
        return

    try:
        with open(WATERMARK_FILE, "r", encoding="utf-8") as watermark_file:
            watermark = json.load(watermark_file)
        if not isinstance(watermark, dict):
            raise ValueError("Bronze watermark must be a JSON object")
    except (OSError, ValueError) as exc:
        log.warning("Skipping landing retention; Bronze watermark is unavailable: %s", exc)
        return

    now_ts = time.time()
    cutoff_ts = now_ts - (max_age_hours * 3600)
    deleted_count = 0
    reclaimed_bytes = 0
    deleted_paths = []

    for root, _, files in os.walk(LANDING_DIR):
        for f in files:
            if f.endswith(".ndjson"):
                file_path = os.path.join(root, f)
                try:
                    stat = os.stat(file_path)
                    processed_mtime = watermark.get(file_path)
                    if (
                        stat.st_mtime < cutoff_ts
                        and isinstance(processed_mtime, (int, float))
                        and abs(processed_mtime - stat.st_mtime) < 1e-6
                    ):
                        reclaimed_bytes += stat.st_size
                        os.remove(file_path)
                        deleted_count += 1
                        deleted_paths.append(file_path)
                except Exception as e:
                    log.warning("Could not delete %s: %s", file_path, e)

    if deleted_paths:
        for file_path in deleted_paths:
            watermark.pop(file_path, None)
        temporary_path = f"{WATERMARK_FILE}.tmp"
        with open(temporary_path, "w", encoding="utf-8") as watermark_file:
            json.dump(watermark, watermark_file)
            watermark_file.flush()
            os.fsync(watermark_file.fileno())
        os.replace(temporary_path, WATERMARK_FILE)

    log.info("Pruned %d files (%.2f MB) from landing zone", deleted_count, reclaimed_bytes / (1024 * 1024))


def run_database_retention():
    """Prune rows exceeding retention periods in PostgreSQL."""
    if not psycopg2:
        return

    conn = None
    try:
        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB,
            user=PG_USER, password=PG_PASS
        )
        cur = conn.cursor()

        # 1. Audit tables (30 days retention)
        log.info("Cleaning audit schema tables (>30 days old)...")
        cur.execute("DELETE FROM audit.dq_violations WHERE logged_at < NOW() - INTERVAL '30 days'")
        dq_del = cur.rowcount
        cur.execute("DELETE FROM audit.ingest_log WHERE logged_at < NOW() - INTERVAL '30 days'")
        ingest_del = cur.rowcount
        cur.execute("DELETE FROM audit.job_runs WHERE logged_at < NOW() - INTERVAL '30 days'")
        runs_del = cur.rowcount
        log.info("Deleted from audit: %d violations, %d ingest logs, %d job runs", dq_del, ingest_del, runs_del)

        # 2. Gold tables (90 days retention)
        gold_tables = [
            "txn_volume_hourly", "atm_health_snapshot", "card_auth_summary",
            "customer_360", "fx_rates_latest", "fraud_alert_dashboard",
            "interbank_net_positions", "channel_usage_daily", "lending_portfolio",
            "remittance_inflows"
        ]
        for tbl in gold_tables:
            cur.execute(f"DELETE FROM gold.{tbl} WHERE dt < CURRENT_DATE - 90")

        # 3. Data Quality health check
        cur.execute(
            """
            SELECT source_system, violation_type, SUM(record_count) as total_flagged
            FROM audit.dq_violations
            WHERE logged_at >= NOW() - INTERVAL '24 hours'
            GROUP BY source_system, violation_type
            ORDER BY total_flagged DESC
            LIMIT 10
            """
        )
        violations = cur.fetchall()
        log.info("--- Data Quality Report (Last 24 Hours) ---")
        if violations:
            for sys_name, v_type, cnt in violations:
                log.info("System: %-18s | Issue: %-16s | Records: %d", sys_name, v_type, cnt)
        else:
            log.info("No DQ violations recorded in the last 24 hours.")

        conn.commit()
        cur.close()

    except Exception as e:
        log.exception("Database retention error")
        raise
    finally:
        if conn is not None:
            conn.close()


def main():
    log.info("Starting Governance & Retention Job")
    prune_landing_zone(max_age_hours=24)
    run_database_retention()
    log.info("Governance Job finished successfully")


if __name__ == "__main__":
    main()
