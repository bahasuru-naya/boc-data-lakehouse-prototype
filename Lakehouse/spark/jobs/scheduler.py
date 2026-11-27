"""
BOC Data Lakehouse – Master Spark Pipeline Scheduler
Runs lightweight periodic micro-batches:
  - Bronze Ingest: every 90 seconds
  - Silver Clean & Mask: every 10 minutes
  - Gold Aggregations: every 20 minutes
  - Governance & Retention: daily at 02:00 IST

Uses a pipeline execution lock to serialize jobs on the single-worker Spark
cluster while retaining scheduled Silver and Gold runs behind Bronze work.
"""

import os
import sys
import time
import signal
import subprocess
import threading
import logging
import tempfile
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.interval import IntervalTrigger
from apscheduler.triggers.cron import CronTrigger

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s – %(message)s",
)
log = logging.getLogger("scheduler")

JOBS_DIR = os.path.dirname(os.path.abspath(__file__))
pipeline_lock = threading.Lock()


def tail_lines(log_file, limit: int = 15, max_bytes: int = 65536) -> list:
    log_file.flush()
    log_file.seek(0, os.SEEK_END)
    end = log_file.tell()
    log_file.seek(max(0, end - max_bytes))
    lines = log_file.read().splitlines()
    if len(lines) <= limit:
        return lines
    head_count = min(10, limit // 2)
    tail_count = limit - head_count
    return lines[:head_count] + ["... (truncated) ..."] + lines[-tail_count:]


def run_pipeline_step(script_name: str, timeout_sec: int = 600, wait_for_lock: bool = False):
    script_path = os.path.join(JOBS_DIR, f"{script_name}.py")
    if not os.path.exists(script_path):
        log.error("Job script not found: %s", script_path)
        return

    # One Spark application runs at a time. Silver and Gold wait for an active
    # Bronze batch to finish instead of being starved by frequent Bronze ticks.
    if not pipeline_lock.acquire(blocking=wait_for_lock):
        log.warning("Skipping %s: another Spark pipeline is still active.", script_name)
        return False

    try:
        log.info(">>> Executing job: %s", script_name)
        with tempfile.TemporaryFile(
            mode="w+t", encoding="utf-8", errors="replace"
        ) as stdout_file, tempfile.TemporaryFile(
            mode="w+t", encoding="utf-8", errors="replace"
        ) as stderr_file:
            try:
                proc = subprocess.run(
                    [sys.executable, script_path],
                    timeout=timeout_sec,
                    stdout=stdout_file,
                    stderr=stderr_file,
                    text=True,
                )
            except subprocess.TimeoutExpired:
                log.error("<<< Job %s timed out after %d seconds", script_name, timeout_sec)
                for line in tail_lines(stderr_file, limit=15):
                    log.error("  [%s:ERR] %s", script_name, line)
                for line in tail_lines(stdout_file, limit=10):
                    log.info("  [%s] %s", script_name, line)
                return False
            stdout = tail_lines(stdout_file, limit=10)
            stderr = tail_lines(stderr_file, limit=15)

        if proc.returncode == 0:
            log.info("<<< Job %s succeeded", script_name)
            for line in stdout:
                log.info("  [%s] %s", script_name, line)
        else:
            log.error("<<< Job %s failed (code %d)", script_name, proc.returncode)
            for line in stderr:
                log.error("  [%s:ERR] %s", script_name, line)
            for line in stdout:
                log.info("  [%s] %s", script_name, line)
    except (OSError, subprocess.SubprocessError) as exc:
        log.exception("<<< Job %s could not be launched: %s", script_name, exc)
    finally:
        pipeline_lock.release()


def main():
    log.info("Initializing BOC Lakehouse Job Scheduler")

    scheduler = BackgroundScheduler(timezone="Asia/Colombo")

    # 1. Bronze ingestion (every 90 seconds)
    scheduler.add_job(
        func=lambda: run_pipeline_step("bronze_ingest", timeout_sec=900),
        trigger=IntervalTrigger(seconds=90),
        id="job_bronze_ingest",
        name="Bronze Landing Ingestion",
        max_instances=1,
        coalesce=True,
    )

    # 2. Silver standardization & PII masking (every 10 minutes)
    scheduler.add_job(
        func=lambda: run_pipeline_step("silver_clean", timeout_sec=600, wait_for_lock=True),
        trigger=IntervalTrigger(minutes=10),
        id="job_silver_clean",
        name="Silver Cleaning and Masking",
        max_instances=1,
        coalesce=True,
    )

    # 3. Gold analytical aggregations (every 20 minutes)
    scheduler.add_job(
        func=lambda: run_pipeline_step("gold_aggregations", timeout_sec=600, wait_for_lock=True),
        trigger=IntervalTrigger(minutes=20),
        id="job_gold_aggregations",
        name="Gold Aggregations and Mart Push",
        max_instances=1,
        coalesce=True,
    )

    # 4. Governance & Data Retention (daily at 02:00 IST)
    scheduler.add_job(
        func=lambda: run_pipeline_step("governance", timeout_sec=300),
        trigger=CronTrigger(hour=2, minute=0, timezone="Asia/Colombo"),
        id="job_governance",
        name="Data Governance and Retention Cleanup",
        max_instances=1,
        coalesce=True,
    )

    def shutdown(sig, frame):
        log.info("Received signal %d, shutting down scheduler...", sig)
        scheduler.shutdown(wait=True)
        sys.exit(0)

    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    # Kick off bronze immediately on boot
    log.info("Running initial bootstrap bronze ingestion...")
    run_pipeline_step("bronze_ingest", timeout_sec=900)

    scheduler.start()
    log.info("Scheduler active. Active jobs: bronze (90s), silver (10m), gold (20m), governance (daily 02:00)")

    while True:
        time.sleep(30)


if __name__ == "__main__":
    main()
