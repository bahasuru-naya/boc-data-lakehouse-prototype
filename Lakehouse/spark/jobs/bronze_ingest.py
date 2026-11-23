"""
BOC Data Lakehouse – Bronze Ingestion Job
Scans /data/landing for new NDJSON files, reads them into Spark,
and writes raw Delta at s3a://boclakehouse/bronze/.
"""

import os
import json
import time
import hashlib
import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s – %(message)s",
)
log = logging.getLogger("bronze_ingest")

try:
    import psycopg2
except ImportError:
    psycopg2 = None
    log.warning("psycopg2 not available – audit logging disabled")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, BooleanType, TimestampType

# ---------------------------------------------------------------------------
# Configuration (all from env, with sensible defaults matching .env)
# ---------------------------------------------------------------------------
SPARK_MASTER        = os.environ.get("SPARK_MASTER",        "spark://spark-master:7077")
SPARK_DRIVER_MEM    = os.environ.get("SPARK_DRIVER_MEMORY", "384m")
SPARK_EXEC_MEM      = os.environ.get("SPARK_EXECUTOR_MEMORY","384m")
SPARK_EXEC_OVERHEAD = os.environ.get("SPARK_EXECUTOR_MEMORY_OVERHEAD", "128m")

MINIO_ENDPOINT      = os.environ.get("MINIO_ENDPOINT",      "http://minio:9000")
MINIO_BUCKET        = os.environ.get("MINIO_BUCKET",        "boclakehouse")
MINIO_ACCESS_KEY    = os.environ.get("MINIO_ROOT_USER",     "minioadmin")
MINIO_SECRET_KEY    = os.environ.get("MINIO_ROOT_PASSWORD",  "MinioLake2026!")
BRONZE_PATH         = os.environ.get("BRONZE_PATH",         "s3a://boclakehouse/bronze/")

PG_HOST             = os.environ.get("POSTGRES_HOST",       "postgres")
PG_PORT             = int(os.environ.get("POSTGRES_PORT",   "5432"))
PG_DB               = os.environ.get("POSTGRES_DB",         "boc_lakehouse")
PG_USER             = os.environ.get("POSTGRES_USER",       "boc_user")
PG_PASS             = os.environ.get("POSTGRES_PASSWORD",   "BocLake2026!")

LANDING_DIR         = os.environ.get("LANDING_DIR",         "/data/landing")
WATERMARK_FILE      = os.environ.get("BRONZE_WATERMARK",    "/tmp/bronze_watermark.json")
MAX_FILES_PER_RUN   = int(os.environ.get("BRONZE_MAX_FILES_PER_RUN", "200"))
WRITE_PARTITIONS     = max(1, int(os.environ.get("SPARK_WRITE_PARTITIONS", "4")))


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def get_spark() -> SparkSession:
    """Build (or reuse) a SparkSession with Delta + S3A configured."""
    builder = (
        SparkSession.builder
        .appName("BOC_Bronze_Ingest")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", SPARK_DRIVER_MEM)
        .config("spark.sql.warehouse.dir", f"s3a://{MINIO_BUCKET}/warehouse")
        .config("spark.executor.memory", SPARK_EXEC_MEM)
        .config("spark.executor.memoryOverhead", SPARK_EXEC_OVERHEAD)
        .config("spark.executor.cores", "1")
        # Delta extensions
        .config("spark.sql.extensions",
                "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # S3A / MinIO
        .config("spark.hadoop.fs.s3a.endpoint",            MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key",          MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key",          MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access",   "true")
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        # Delta + S3A: disable multi-part manifest
        .config("spark.delta.logStore.class",
                "org.apache.spark.sql.delta.storage.S3SingleDriverLogStore")
        # Shuffle / serialization
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.shuffle.partitions", "2")
    )
    return builder.getOrCreate()


def load_watermark() -> dict:
    """Load the processed-files watermark dict from disk."""
    if not os.path.exists(WATERMARK_FILE):
        return {}
    try:
        with open(WATERMARK_FILE, "r", encoding="utf-8") as fh:
            watermark = json.load(fh)
    except json.JSONDecodeError as exc:
        raise RuntimeError(f"Watermark file is corrupt: {WATERMARK_FILE}") from exc
    if not isinstance(watermark, dict):
        raise RuntimeError(f"Watermark file must contain a JSON object: {WATERMARK_FILE}")
    return watermark


def save_watermark(watermark: dict) -> None:
    """Persist the watermark dict to disk."""
    try:
        directory = os.path.dirname(WATERMARK_FILE) or "."
        os.makedirs(directory, exist_ok=True)
        temporary_path = f"{WATERMARK_FILE}.tmp"
        with open(temporary_path, "w", encoding="utf-8") as fh:
            json.dump(watermark, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(temporary_path, WATERMARK_FILE)
        log.info("Watermark updated: %d tracked files", len(watermark))
    except Exception as exc:
        log.exception("Failed to save watermark: %s", exc)
        raise


def scan_new_files(watermark: dict) -> list:
    """
    Walk LANDING_DIR recursively; return paths of *.ndjson files whose
    mtime is different from the recorded value (new or changed).
    """
    new_files = []
    if not os.path.isdir(LANDING_DIR):
        log.warning("Landing directory not found: %s", LANDING_DIR)
        return new_files

    for root, _dirs, files in os.walk(LANDING_DIR):
        for fname in files:
            if not fname.endswith(".ndjson"):
                continue
            fpath = os.path.join(root, fname)
            try:
                mtime = os.path.getmtime(fpath)
            except OSError:
                continue
            if fname.startswith("mm") and time.time() - mtime < 65:
                continue
            if watermark.get(fpath) != mtime:
                new_files.append((fpath, mtime))

    log.info("Found %d new/changed NDJSON files", len(new_files))
    return new_files


def audit_log(files_processed: int, rows_written: int, status: str, message: str) -> None:
    """Write a row to audit.ingest_log in PostgreSQL."""
    if psycopg2 is None:
        return
    try:
        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB,
            user=PG_USER, password=PG_PASS,
            connect_timeout=10,
        )
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO audit.ingest_log
                        (job_name, layer, files_processed, rows_written, status, message, logged_at)
                    VALUES (%s, %s, %s, %s, %s, %s, NOW())
                    """,
                    ("bronze_ingest", "bronze", files_processed, rows_written, status, message),
                )
        conn.close()
    except Exception as exc:
        log.error("Audit log write failed: %s", exc)


# ---------------------------------------------------------------------------
# Main ingestion logic
# ---------------------------------------------------------------------------

def ingest(spark: SparkSession, file_paths: list) -> int:
    """
    Read new NDJSON files, parse, and write to Bronze Delta.
    Returns the number of rows written.
    """
    # Read all files as raw text, ignoring blank lines and keeping the input file name
    df_raw = (
        spark.read
        .option("wholetext", "false")
        .text(file_paths)
        .filter(F.length(F.trim(F.col("value"))) > 0)
        .withColumn("_ingest_file", F.input_file_name())
        .withColumn("_ingest_ts",   F.current_timestamp())
    )

    # Parse each line as JSON – keep payload as a raw JSON string
    df_parsed = df_raw.select(
        F.get_json_object(F.col("value"), "$.event_id")         .cast(StringType())  .alias("event_id"),
        F.get_json_object(F.col("value"), "$.source_system")    .cast(StringType())  .alias("source_system"),
        F.get_json_object(F.col("value"), "$.event_type")       .cast(StringType())  .alias("event_type"),
        F.get_json_object(F.col("value"), "$.event_time")       .cast(StringType())  .alias("event_time"),
        F.get_json_object(F.col("value"), "$.emitted_at")       .cast(StringType())  .alias("emitted_at"),
        F.get_json_object(F.col("value"), "$.ingest_mode")      .cast(StringType())  .alias("ingest_mode"),
        F.get_json_object(F.col("value"), "$.schema_version")   .cast(StringType())  .alias("schema_version"),
        F.get_json_object(F.col("value"), "$.synthetic")        .cast(BooleanType()) .alias("synthetic"),
        F.get_json_object(F.col("value"), "$.payload")          .cast(StringType())  .alias("payload"),
        F.col("_ingest_file"),
        F.col("_ingest_ts"),
    )

    invalid_row = (
        df_parsed
        .filter(F.col("event_id").isNull() & F.col("source_system").isNull())
        .select("_ingest_file")
        .limit(1)
        .first()
    )
    if invalid_row:
        raise ValueError(
            "Malformed NDJSON record found in "
            f"{invalid_row['_ingest_file']}; the file was not checkpointed"
        )

    df_valid = df_parsed.filter(
        F.col("event_id").isNotNull() | F.col("source_system").isNotNull()
    )

    # Derive partition column `dt` from event_time (format: 2026-11-16T14:30:00...)
    event_date = F.regexp_extract(F.col("event_time"), r"^(\d{4}-\d{2}-\d{2})", 1)
    df_final = df_valid.withColumn(
        "dt",
        F.when(F.length(event_date) > 0, event_date)
         .otherwise(F.date_format(F.current_timestamp(), "yyyy-MM-dd"))
    )

    # Bound shuffle parallelism to the local worker's available cores.
    df_final = df_final.repartition(WRITE_PARTITIONS, F.col("source_system"), F.col("dt"))

    (
        df_final.write
        .format("delta")
        .mode("append")
        .partitionBy("source_system", "dt")
        .option("mergeSchema", "true")
        .save(BRONZE_PATH)
    )
    from delta.tables import DeltaTable

    written_rows = None
    try:
        metrics_row = (
            DeltaTable.forPath(spark, BRONZE_PATH)
            .history(1)
            .select("operationMetrics")
            .first()
        )
        operation_metrics = metrics_row["operationMetrics"] if metrics_row else None
        written_rows = operation_metrics.get("numOutputRows") if operation_metrics else None
    except Exception as e:
        log.warning("Could not retrieve Delta operationMetrics: %s", e)

    if written_rows is None:
        row_count = df_final.count()
    else:
        row_count = int(written_rows)
    log.info("Wrote %d rows to Bronze Delta at %s", row_count, BRONZE_PATH)
    return row_count


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    start = time.time()
    log.info("=== Bronze Ingest START ===")

    watermark = load_watermark()
    new_files = scan_new_files(watermark)

    if not new_files:
        log.info("Nothing new to ingest – exiting cleanly")
        audit_log(0, 0, "SKIP", "No new files found")
        return

    if MAX_FILES_PER_RUN < 1:
        raise ValueError("BRONZE_MAX_FILES_PER_RUN must be a positive integer")
    new_files.sort(key=lambda item: (item[1], item[0]))
    batch_files = new_files[:MAX_FILES_PER_RUN]
    file_paths = [fp for fp, _mtime in batch_files]
    if len(new_files) > len(batch_files):
        log.info(
            "Processing %d files now; %d files remain for later scheduler runs",
            len(batch_files),
            len(new_files) - len(batch_files),
        )

    spark = None
    rows_written = 0
    try:
        spark = get_spark()
        rows_written = ingest(spark, file_paths)

        # Update watermark only on success
        for fpath, mtime in batch_files:
            watermark[fpath] = mtime
        save_watermark(watermark)

        elapsed = time.time() - start
        msg = f"Processed {len(batch_files)} files, {rows_written} rows in {elapsed:.1f}s"
        log.info(msg)
        audit_log(len(batch_files), rows_written, "OK", msg)

    except Exception as exc:
        log.exception("Bronze ingest failed: %s", exc)
        audit_log(len(batch_files), 0, "ERROR", str(exc))
        raise
    finally:
        if spark:
            spark.stop()

    log.info("=== Bronze Ingest END ===")


if __name__ == "__main__":
    main()
