"""
BOC Data Lakehouse – Silver Cleaning and Standardization Job
Reads raw events from Bronze Delta, standardizes schemas, cleans,
masks PII with SHA256 keyed salt, validates contracts, tags DQ anomalies,
and writes to Silver Delta.
"""

import os
import sys
import uuid
import datetime
import logging
from typing import Optional

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s – %(message)s",
)
log = logging.getLogger("silver_clean")

try:
    import psycopg2
except ImportError:
    psycopg2 = None
    log.warning("psycopg2 not available – audit logging disabled")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType,
    IntegerType, BooleanType, TimestampType, MapType
)

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SPARK_MASTER     = os.environ.get("SPARK_MASTER",        "spark://spark-master:7077")
SPARK_DRIVER_MEM = os.environ.get("SPARK_DRIVER_MEMORY", "384m")
SPARK_EXEC_MEM   = os.environ.get("SPARK_EXECUTOR_MEMORY","384m")
SPARK_EXEC_OVERHEAD = os.environ.get("SPARK_EXECUTOR_MEMORY_OVERHEAD", "128m")

MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT",      "http://minio:9000")
MINIO_BUCKET     = os.environ.get("MINIO_BUCKET",       "boclakehouse")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER",     "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD",  "MinioLake2026!")

BRONZE_PATH      = os.environ.get("BRONZE_PATH",         "s3a://boclakehouse/bronze/")
SILVER_PATH      = os.environ.get("SILVER_PATH",         "s3a://boclakehouse/silver/")

PG_HOST          = os.environ.get("POSTGRES_HOST",       "postgres")
PG_PORT          = int(os.environ.get("POSTGRES_PORT",   "5432"))
PG_DB            = os.environ.get("POSTGRES_DB",         "boc_lakehouse")
PG_USER          = os.environ.get("POSTGRES_USER",       "boc_user")
PG_PASS          = os.environ.get("POSTGRES_PASSWORD",   "BocLake2026!")

PII_SALT         = os.environ.get("PII_MASK_KEY",        "BOCPIIMaskKey2026Secret")
PII_FIELDS = (
    "customer_id",
    "account_no",
    "from_account",
    "to_account",
    "beneficiary_account",
    "customer_account",
    "card_token",
    "nic",
    "mobile",
    "phone",
    "email",
    "name",
)


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("BOC_Silver_Clean")
        .master(SPARK_MASTER)
        .config("spark.driver.memory", SPARK_DRIVER_MEM)
        .config("spark.sql.warehouse.dir", f"s3a://{MINIO_BUCKET}/warehouse")
        .config("spark.executor.memory", SPARK_EXEC_MEM)
        .config("spark.executor.memoryOverhead", SPARK_EXEC_OVERHEAD)
        .config("spark.executor.cores", "1")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.datasource.delta.dynamicPartitionOverwrite.enabled", "true")
        .config("spark.default.parallelism", "2")
        .getOrCreate()
    )


def mask_column(col_expr, salt=PII_SALT):
    """Native Spark SQL SHA-256 keyed mask to avoid Python UDF IPC overhead."""
    masked_hex = F.upper(F.substring(F.sha2(F.concat(F.lit(salt), col_expr.cast("string")), 256), 1, 16))
    return F.when(
        col_expr.isNotNull() & (F.length(F.trim(col_expr.cast("string"))) > 0),
        F.concat(F.lit("MASKED_"), masked_hex)
    ).otherwise(None)


def log_dq_violation(
    system: str,
    field: Optional[str],
    v_type: str,
    v_val: Optional[str],
    count: int,
    job_id: str,
):
    if not psycopg2:
        return
    try:
        conn = psycopg2.connect(
            host=PG_HOST, port=PG_PORT, dbname=PG_DB,
            user=PG_USER, password=PG_PASS
        )
        cur = conn.cursor()
        cur.execute(
            """
            INSERT INTO audit.dq_violations (source_system, field_name, violation_type, violation_value, record_count, job_id)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (system, field, v_type, v_val, count, job_id)
        )
        conn.commit()
        cur.close()
        conn.close()
    except Exception as e:
        log.warning("Could not record DQ violation to Postgres: %s", e)


# System payload schemas
SCHEMAS = {
    "core_banking": StructType([
        StructField("txn_id", StringType(), True),
        StructField("account_no", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("branch_code", StringType(), True),
        StructField("dr_cr", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("narration", StringType(), True),
        StructField("balance_after", DoubleType(), True),
    ]),
    "teller": StructType([
        StructField("teller_txn_id", StringType(), True),
        StructField("branch_code", StringType(), True),
        StructField("teller_id", StringType(), True),
        StructField("account_no", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("txn_type", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
    ]),
    "atm_network": StructType([
        StructField("atm_id", StringType(), True),
        StructField("atm_type", StringType(), True),
        StructField("stan", StringType(), True),
        StructField("card_bin", StringType(), True),
        StructField("card_last4", StringType(), True),
        StructField("network", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("response_code", StringType(), True),
        StructField("approved", BooleanType(), True),
        StructField("branch_code", StringType(), True),
        StructField("state", StringType(), True),
        StructField("cash_level_pct", IntegerType(), True),
    ]),
    "cards": StructType([
        StructField("auth_id", StringType(), True),
        StructField("card_token", StringType(), True),
        StructField("bin", StringType(), True),
        StructField("last4", StringType(), True),
        StructField("network", StringType(), True),
        StructField("card_type", StringType(), True),
        StructField("merchant", StringType(), True),
        StructField("mid", StringType(), True),
        StructField("mcc", IntegerType(), True),
        StructField("amount", DoubleType(), True),
        StructField("currency", StringType(), True),
        StructField("entry_mode", StringType(), True),
        StructField("response_code", StringType(), True),
    ]),
    "mobile_flex": StructType([
        StructField("session_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("device_os", StringType(), True),
        StructField("app_version", StringType(), True),
        StructField("district", StringType(), True),
        StructField("auth_method", StringType(), True),
        StructField("result", StringType(), True),
        StructField("txn_ref", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("feature", StringType(), True),
        StructField("sessions", IntegerType(), True),
        StructField("unique_users", IntegerType(), True),
        StructField("failures", IntegerType(), True),
    ]),
    "internet_banking": StructType([
        StructField("session_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("browser", StringType(), True),
        StructField("result", StringType(), True),
        StructField("txn_ref", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("feature", StringType(), True),
        StructField("sessions", IntegerType(), True),
        StructField("unique_users", IntegerType(), True),
        StructField("failures", IntegerType(), True),
    ]),
    "fraud_aml": StructType([
        StructField("alert_id", StringType(), True),
        StructField("case_id", StringType(), True),
        StructField("str_id", StringType(), True),
        StructField("rule_id", StringType(), True),
        StructField("severity", StringType(), True),
        StructField("risk_score", IntegerType(), True),
        StructField("customer_id", StringType(), True),
        StructField("channel", StringType(), True),
    ]),
    "lending": StructType([
        StructField("application_id", StringType(), True),
        StructField("loan_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("tenor_months", IntegerType(), True),
        StructField("bureau_score", IntegerType(), True),
        StructField("decision", StringType(), True),
        StructField("outstanding", DoubleType(), True),
        StructField("days_past_due", IntegerType(), True),
        StructField("dpd_bucket", StringType(), True),
        StructField("stage_ifrs9", IntegerType(), True),
    ]),
    "treasury": StructType([
        StructField("deal_id", StringType(), True),
        StructField("pair", StringType(), True),
        StructField("side", StringType(), True),
        StructField("notional", DoubleType(), True),
        StructField("rate", DoubleType(), True),
        StructField("deal_type", StringType(), True),
        StructField("buy", DoubleType(), True),
        StructField("buy_tt", DoubleType(), True),
        StructField("buy_notes", DoubleType(), True),
        StructField("sell", DoubleType(), True),
        StructField("sell_tt", DoubleType(), True),
        StructField("sell_notes", DoubleType(), True),
        StructField("mid", StringType(), True),
        StructField("source", StringType(), True),
    ]),
    "trade_finance": StructType([
        StructField("remit_ref", StringType(), True),
        StructField("sender_country", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("amount_fcy", DoubleType(), True),
        StructField("rate", DoubleType(), True),
        StructField("amount_lkr", DoubleType(), True),
        StructField("purpose", StringType(), True),
    ]),
    "interbank": StructType([
        StructField("cefts_ref", StringType(), True),
        StructField("direction", StringType(), True),
        StructField("counter_bank", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("status", StringType(), True),
    ]),
    "customer_kyc": StructType([
        StructField("customer_id", StringType(), True),
        StructField("name", StringType(), True),
        StructField("nic", StringType(), True),
        StructField("mobile", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("district", StringType(), True),
        StructField("language", StringType(), True),
        StructField("status", StringType(), True),
        StructField("account_count", IntegerType(), True),
    ]),
    "boc_connect": StructType([
        StructField("agent_id", StringType(), True),
        StructField("agent_kind", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("auth_mode", StringType(), True),
        StructField("cash_in", DoubleType(), True),
        StructField("cash_out", DoubleType(), True),
        StructField("commission", DoubleType(), True),
        StructField("customer_account", StringType(), True),
        StructField("dsd", StringType(), True),
        StructField("status", StringType(), True),
        StructField("txn_count", IntegerType(), True),
        StructField("txn_id", StringType(), True),
        StructField("txn_type", StringType(), True),
    ]),
    "cflex_corporate": StructType([
        StructField("amount", DoubleType(), True),
        StructField("approval_level", IntegerType(), True),
        StructField("approver", StringType(), True),
        StructField("beneficiary_account", StringType(), True),
        StructField("beneficiary_bank", StringType(), True),
        StructField("corp_id", StringType(), True),
        StructField("corporate", StringType(), True),
        StructField("decision", StringType(), True),
        StructField("endpoint", StringType(), True),
        StructField("erp", StringType(), True),
        StructField("file_id", StringType(), True),
        StructField("initiated_by", StringType(), True),
        StructField("line_no", IntegerType(), True),
        StructField("lines", IntegerType(), True),
        StructField("narration", StringType(), True),
        StructField("payment_ref", StringType(), True),
        StructField("payment_type", StringType(), True),
        StructField("records_returned", IntegerType(), True),
        StructField("status", StringType(), True),
        StructField("total_amount", DoubleType(), True),
    ]),
    "contact_center": StructType([
        StructField("agent_id", StringType(), True),
        StructField("answered", IntegerType(), True),
        StructField("avg_handle_sec", IntegerType(), True),
        StructField("bot_resolved", BooleanType(), True),
        StructField("call_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("chat_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("disposition", StringType(), True),
        StructField("duration_sec", IntegerType(), True),
        StructField("intent", StringType(), True),
        StructField("interaction_id", StringType(), True),
        StructField("language", StringType(), True),
        StructField("offered", IntegerType(), True),
        StructField("priority", StringType(), True),
        StructField("queue", StringType(), True),
        StructField("score", IntegerType(), True),
        StructField("sla_pct", DoubleType(), True),
        StructField("ticket_id", StringType(), True),
        StructField("wait_sec", IntegerType(), True),
    ]),
    "digi_centre": StructType([
        StructField("account_no", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("centre", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("event", StringType(), True),
        StructField("kiosk_id", StringType(), True),
        StructField("lines", IntegerType(), True),
        StructField("paper_low", BooleanType(), True),
        StructField("service", StringType(), True),
        StructField("status", StringType(), True),
        StructField("txn_count", IntegerType(), True),
        StructField("uptime_pct", DoubleType(), True),
        StructField("visitors_last_15m", IntegerType(), True),
    ]),
    "gl_finance": StructType([
        StructField("amount", DoubleType(), True),
        StructField("as_of_date", StringType(), True),
        StructField("branch_code", StringType(), True),
        StructField("closing_cr", DoubleType(), True),
        StructField("closing_dr", DoubleType(), True),
        StructField("cost_centre", StringType(), True),
        StructField("cr_gl", StringType(), True),
        StructField("dr_gl", StringType(), True),
        StructField("gl_code", StringType(), True),
        StructField("journal_id", StringType(), True),
        StructField("narration", StringType(), True),
        StructField("posting_date", StringType(), True),
    ]),
    "infra_logs": StructType([
        StructField("action", StringType(), True),
        StructField("cpu_avg", DoubleType(), True),
        StructField("cpu_max", DoubleType(), True),
        StructField("cpu_pct", DoubleType(), True),
        StructField("disk_used_pct", DoubleType(), True),
        StructField("duration_ms", IntegerType(), True),
        StructField("host", StringType(), True),
        StructField("hour", StringType(), True),
        StructField("level", StringType(), True),
        StructField("mem_pct", DoubleType(), True),
        StructField("message", StringType(), True),
        StructField("p95_latency_ms", IntegerType(), True),
        StructField("rows_examined", IntegerType(), True),
        StructField("sensor", StringType(), True),
        StructField("service", StringType(), True),
        StructField("severity", StringType(), True),
        StructField("signature", StringType(), True),
        StructField("src_zone", StringType(), True),
        StructField("table", StringType(), True),
        StructField("tps", IntegerType(), True),
        StructField("trace_id", StringType(), True),
    ]),
    "ipg": StructType([
        StructField("amount", DoubleType(), True),
        StructField("auth_code", StringType(), True),
        StructField("currency", StringType(), True),
        StructField("gross", DoubleType(), True),
        StructField("latency_ms", IntegerType(), True),
        StructField("mdr_amount", DoubleType(), True),
        StructField("mdr_pct", DoubleType(), True),
        StructField("merchant", StringType(), True),
        StructField("method", StringType(), True),
        StructField("mid", StringType(), True),
        StructField("net", DoubleType(), True),
        StructField("order_id", StringType(), True),
        StructField("reason", StringType(), True),
        StructField("settle_date", StringType(), True),
        StructField("txn_count", IntegerType(), True),
    ]),
}


def main():
    job_id = f"silver_clean_{uuid.uuid4().hex[:8]}"
    start_time = datetime.datetime.now()
    log.info("Starting Silver Clean Job %s", job_id)

    spark = get_spark()

    try:
        # Check if Bronze Delta table exists
        try:
            bronze_df = spark.read.format("delta").load(BRONZE_PATH)
        except Exception as e:
            log.warning("No Bronze Delta table found at %s: %s", BRONZE_PATH, e)
            return

        total_written = 0

        # Process each system using partition pruning for efficiency
        for sys_id, schema in SCHEMAS.items():
            log.info("Processing system: %s", sys_id)
            sys_raw = bronze_df.filter(F.col("source_system") == sys_id)

            # Deduplicate per system
            sys_deduped = sys_raw.dropDuplicates(["event_id"])

            # Flag Data Quality
            # MALFORMED: event_id is null or payload is null or empty
            # LATE: event_time < emitted_at - 60 minutes
            sys_flagged = sys_deduped.withColumn(
                "_dq_flag",
                F.when(
                    F.col("event_id").isNull() | (F.col("payload").isNull()) | (F.length(F.trim(F.col("payload"))) == 0),
                    F.lit("MALFORMED")
                )
                .when(
                    (F.col("event_time").isNotNull()) & (F.col("emitted_at").isNotNull()) &
                    (F.to_timestamp(F.col("event_time")) < F.to_timestamp(F.col("emitted_at")) - F.expr("INTERVAL 60 MINUTES")),
                    F.lit("LATE")
                )
                .otherwise(F.lit("OK"))
            )

            # Parse payload
            parsed_df = sys_flagged.withColumn("parsed", F.from_json(F.col("payload"), schema))
            for field in schema.fields:
                parsed_df = parsed_df.withColumn(f"p_{field.name}", F.col(f"parsed.{field.name}"))
            parsed_df = parsed_df.drop("parsed")

            # Apply PII Masking via native Spark SQL expressions
            cols = set(parsed_df.columns)
            for field in PII_FIELDS:
                source_column = f"p_{field}"
                if source_column not in cols:
                    continue
                masked_column = (
                    "masked_customer_id"
                    if field == "customer_id"
                    else f"masked_{field}"
                )
                parsed_df = parsed_df.withColumn(
                    masked_column,
                    mask_column(F.col(source_column)),
                ).drop(source_column)
            parsed_df = parsed_df.drop("payload")

            # Add Lineage
            final_sys_df = (
                parsed_df
                .withColumn("_lineage_source_layer", F.lit("bronze"))
                .withColumn("_lineage_job_id", F.lit(job_id))
                .withColumn("_lineage_processed_at", F.current_timestamp())
            )

            dq_counts = final_sys_df.groupBy("_dq_flag").count().collect()
            cnt = sum(row["count"] for row in dq_counts)
            for row in dq_counts:
                violation_type = row["_dq_flag"]
                if violation_type != "OK":
                    log_dq_violation(
                        sys_id, None, violation_type, None, row["count"], job_id
                    )

            if cnt > 0:
                log.info("Writing %d silver records for system %s", cnt, sys_id)
                (
                    final_sys_df.write
                    .format("delta")
                    .mode("overwrite")
                    .option("replaceWhere", f"source_system = '{sys_id}'")
                    .option("mergeSchema", "true")
                    .partitionBy("source_system", "dt")
                    .save(SILVER_PATH)
                )
                total_written += cnt

        duration_ms = int((datetime.datetime.now() - start_time).total_seconds() * 1000)
        log.info("Silver Clean completed in %d ms, wrote %d records total", duration_ms, total_written)

    except Exception as e:
        log.error("Silver clean job failed: %s", e, exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
