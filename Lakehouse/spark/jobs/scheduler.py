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


def run_pipeline_step(script_name: str, timeout_sec: int = 600):
    script_path = os.path.join(JOBS_DIR, f"{script_name}.py")
    if not os.path.exists(script_path):
        log.error("Job script not found: %s", script_path)
        return

    # Keep one Spark application active, but don't discard a due downstream job.
    if not pipeline_lock.acquire(blocking=False):
        log.info("Another Spark pipeline is active; waiting to run %s.", script_name)
        pipeline_lock.acquire()

    try:
        log.info(">>> Executing job: %s", script_name)
        proc = subprocess.run(
            [sys.executable, script_path],
            timeout=timeout_sec,
            capture_output=True,
            text=True,
        )
        if proc.returncode == 0:
            log.info("<<< Job %s succeeded", script_name)
            if proc.stdout:
                for line in proc.stdout.strip().split("\n")[-10:]:
                    log.info("  [%s] %s", script_name, line)
        else:
            log.error("<<< Job %s failed (code %d)", script_name, proc.returncode)
            if proc.stderr:
                for line in proc.stderr.strip().split("\n")[-15:]:
                    log.error("  [%s:ERR] %s", script_name, line)
    except subprocess.TimeoutExpired as exc:
        log.error("<<< Job %s timed out after %d seconds", script_name, timeout_sec)
        for label, output in (("OUT", exc.stdout), ("ERR", exc.stderr)):
            if output:
                if isinstance(output, bytes):
                    output = output.decode("utf-8", errors="replace")
                lines = [line.strip() for line in output.replace("\r", "\n").splitlines()]
                for line in [line for line in lines if line][-15:]:
                    log.error("  [%s:%s] %s", script_name, label, line)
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
        func=lambda: run_pipeline_step("silver_clean", timeout_sec=600),
        trigger=IntervalTrigger(minutes=10),
        id="job_silver_clean",
        name="Silver Cleaning and Masking",
        max_instances=1,
        coalesce=True,
    )

    # 3. Gold analytical aggregations (every 20 minutes)
    scheduler.add_job(
        func=lambda: run_pipeline_step("gold_aggregations", timeout_sec=600),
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
        scheduler.shutdown(wait=False)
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
