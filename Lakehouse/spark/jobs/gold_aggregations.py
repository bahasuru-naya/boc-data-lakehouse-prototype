"""
BOC Data Lakehouse – Gold Aggregations Job (High Performance)
Aggregates standardized Silver Delta tables into 10 analytical Gold Marts.
Saves to MinIO Delta (s3a://boclakehouse/gold/{table}/) and pushes
to PostgreSQL schema 'gold' for high-concurrency BI dashboards.
"""

import os
import sys
import uuid
import datetime
import logging

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s – %(message)s",
)
log = logging.getLogger("gold_aggregations")

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
SPARK_MASTER     = os.environ.get("SPARK_MASTER",        "spark://spark-master:7077")
SPARK_DRIVER_MEM = os.environ.get("SPARK_DRIVER_MEMORY", "480m")
SPARK_EXEC_MEM   = os.environ.get("SPARK_EXECUTOR_MEMORY","480m")
SPARK_EXEC_OVERHEAD = os.environ.get("SPARK_EXECUTOR_MEMORY_OVERHEAD", "64m")

MINIO_ENDPOINT   = os.environ.get("MINIO_ENDPOINT",      "http://minio:9000")
MINIO_BUCKET     = os.environ.get("MINIO_BUCKET",        "boclakehouse")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER",     "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_ROOT_PASSWORD",  "MinioLake2026!")

SILVER_PATH      = os.environ.get("SILVER_PATH",         "s3a://boclakehouse/silver/")
GOLD_PATH_BASE   = os.environ.get("GOLD_PATH_BASE",      "s3a://boclakehouse/gold/")

PG_HOST          = os.environ.get("POSTGRES_HOST",       "postgres")
PG_PORT          = int(os.environ.get("POSTGRES_PORT",   "5432"))
PG_DB            = os.environ.get("POSTGRES_DB",         "boc_lakehouse")
PG_USER          = os.environ.get("POSTGRES_USER",       "boc_user")
PG_PASS          = os.environ.get("POSTGRES_PASSWORD",   "BocLake2026!")
JDBC_URL         = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"


def get_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("BOC_Gold_Aggregations")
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
        .config("spark.default.parallelism", "4")
        .getOrCreate()
    )


def save_gold_table(df, table_name: str, job_id: str):
    if df is None:
        return

    # Add lineage and cast dt to DateType
    out_df = (
        df
        .withColumn("dt", F.to_date(F.col("dt")))
        .withColumn("_lineage_job_id", F.lit(job_id))
        .withColumn("_lineage_processed_at", F.current_timestamp())
    )

    delta_target = f"{GOLD_PATH_BASE}{table_name}/"
    log.info("Saving Delta table %s to %s", table_name, delta_target)
    try:
        (
            out_df.write
            .format("delta")
            .mode("overwrite")
            .option("mergeSchema", "true")
            .save(delta_target)
        )
    except Exception as e:
        log.exception("Could not write Delta table %s", table_name)
        raise RuntimeError(f"Delta write failed for {table_name}") from e

    log.info("Saving PostgreSQL table gold.%s", table_name)
    try:
        # Load from written Delta table to prevent duplicate evaluation of heavy aggregations
        saved_df = out_df.sparkSession.read.format("delta").load(delta_target)
        (
            saved_df.write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", f"gold.{table_name}")
            .option("user", PG_USER)
            .option("password", PG_PASS)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")
            .mode("overwrite")
            .save()
        )
    except Exception as e:
        log.exception("Could not write JDBC table %s", table_name)
        raise RuntimeError(f"PostgreSQL write failed for {table_name}") from e


def main():
    job_id = f"gold_{uuid.uuid4().hex[:8]}"
    start_time = datetime.datetime.now()
    log.info("Starting Gold Aggregations Job %s", job_id)

    spark = get_spark()

    try:
        # Base reader with time derivation helper
        def get_silver_partition(system_filter):
            df = spark.read.format("delta").load(SILVER_PATH)
            if isinstance(system_filter, list):
                df = df.filter(F.col("source_system").isin(system_filter))
            else:
                df = df.filter(F.col("source_system") == system_filter)
            return df.withColumn(
                "hour_of_day",
                F.coalesce(F.hour(F.to_timestamp(F.col("event_time"))), F.lit(0))
            )

        # -------------------------------------------------------------------
        # 1. txn_volume_hourly (core_banking, teller, mobile_flex)
        # -------------------------------------------------------------------
        try:
            tx_sub = get_silver_partition(["core_banking", "teller", "mobile_flex"]).filter(
                F.col("p_amount").isNotNull()
            )
            cols = set(tx_sub.columns)
            channel_col = F.coalesce(F.col("p_channel"), F.lit("SYSTEM")) if "p_channel" in cols else F.lit("SYSTEM")
            amt_col = F.col("p_amount") if "p_amount" in cols else F.lit(0.0)
            g1 = (
                tx_sub
                .filter(F.col("dt").isNotNull())
                .groupBy("dt", "hour_of_day", "source_system", channel_col.alias("channel"), F.coalesce(F.col("event_type"), F.lit("TRANSACTION")).alias("event_type"))
                .agg(
                    F.count("*").alias("txn_count"),
                    F.coalesce(F.sum(amt_col), F.lit(0.0)).cast("decimal(20,2)").alias("total_amount"),
                    F.coalesce(F.avg(amt_col), F.lit(0.0)).cast("decimal(20,2)").alias("avg_amount")
                )
            )
            save_gold_table(g1, "txn_volume_hourly", job_id)
        except Exception as e:
            log.exception("Failed building txn_volume_hourly")
            raise RuntimeError("Gold aggregation failed: txn_volume_hourly") from e

        # -------------------------------------------------------------------
        # 2. atm_health_snapshot (atm_network)
        # -------------------------------------------------------------------
        try:
            atm_sub = get_silver_partition("atm_network")
            cols = set(atm_sub.columns)
            if "p_atm_id" in cols:
                g2 = (
                    atm_sub
                    .filter(F.col("p_atm_id").isNotNull() & (F.length(F.trim(F.col("p_atm_id"))) > 0))
                    .groupBy("dt", "hour_of_day", F.col("p_atm_id").alias("atm_id"))
                    .agg(
                        F.coalesce(F.first("p_atm_type", ignorenulls=True), F.lit("ATM")).alias("atm_type"),
                        F.coalesce(
                            F.max_by(
                                "p_state",
                                F.when(
                                    F.col("p_state").isNotNull(),
                                    F.struct(F.to_timestamp("event_time"), F.col("event_id")),
                                ),
                            ),
                            F.lit("IN_SERVICE"),
                        ).alias("state"),
                        F.coalesce(
                            F.max_by(
                                "p_cash_level_pct",
                                F.when(
                                    F.col("p_cash_level_pct").isNotNull(),
                                    F.struct(F.to_timestamp("event_time"), F.col("event_id")),
                                ),
                            ),
                            F.lit(80),
                        ).alias("cash_level_pct"),
                        F.coalesce(F.first("p_branch_code", ignorenulls=True), F.lit("001")).alias("branch_code")
                    )
                )
                save_gold_table(g2, "atm_health_snapshot", job_id)
        except Exception as e:
            log.exception("Failed building atm_health_snapshot")
            raise RuntimeError("Gold aggregation failed: atm_health_snapshot") from e

        # -------------------------------------------------------------------
        # 3. card_auth_summary (cards)
        # -------------------------------------------------------------------
        try:
            card_sub = get_silver_partition("cards").filter(F.col("event_type") == "auth_request")
            cols = set(card_sub.columns)
            net_col = F.coalesce(F.col("p_network"), F.lit("VISA")) if "p_network" in cols else F.lit("VISA")
            type_col = F.coalesce(F.col("p_card_type"), F.lit("DEBIT")) if "p_card_type" in cols else F.lit("DEBIT")
            entry_mode_col = F.coalesce(F.col("p_entry_mode"), F.lit("CHIP")) if "p_entry_mode" in cols else F.lit("CHIP")
            resp_code_col = F.col("p_response_code") if "p_response_code" in cols else F.lit("00")
            amount_col = F.col("p_amount") if "p_amount" in cols else F.lit(0.0)
            g3 = (
                card_sub
                .groupBy("dt", net_col.alias("network"), type_col.alias("card_type"), entry_mode_col.alias("entry_mode"))
                .agg(
                    F.count("*").alias("total_auths"),
                    F.sum(F.when(resp_code_col == "00", 1).otherwise(0)).alias("approved_count"),
                    (F.sum(F.when(resp_code_col == "00", 1).otherwise(0)) / F.count("*")).cast("decimal(5,4)").alias("approval_rate"),
                    F.coalesce(F.avg(amount_col), F.lit(0.0)).cast("decimal(20,2)").alias("avg_amount")
                )
            )
            save_gold_table(g3, "card_auth_summary", job_id)
        except Exception as e:
            log.exception("Failed building card_auth_summary")
            raise RuntimeError("Gold aggregation failed: card_auth_summary") from e

        # -------------------------------------------------------------------
        # 4. customer_360 (customer_kyc + lending)
        # -------------------------------------------------------------------
        try:
            cust_sub = get_silver_partition(["customer_kyc", "lending"])
            cols = set(cust_sub.columns)
            if "masked_customer_id" in cols:
                g4 = (
                    cust_sub
                    .filter(F.col("masked_customer_id").isNotNull())
                    .groupBy("dt", "masked_customer_id")
                    .agg(
                        F.coalesce(F.first("p_segment", ignorenulls=True), F.lit("MASS_RETAIL")).alias("segment"),
                        F.coalesce(F.first("p_district", ignorenulls=True), F.lit("COLOMBO")).alias("district"),
                        F.coalesce(F.first("p_language", ignorenulls=True), F.lit("SINHALA")).alias("language"),
                        F.coalesce(F.first("p_account_count", ignorenulls=True), F.lit(1)).alias("account_count"),
                        F.coalesce(F.first("p_status", ignorenulls=True), F.lit("VERIFIED")).alias("kyc_status"),
                        F.lit("UNASSESSED").alias("risk_rating"),
                        F.countDistinct(
                            F.when(F.col("source_system") == "lending", F.col("p_loan_id"))
                        ).alias("loan_count")
                    )
                )
                save_gold_table(g4, "customer_360", job_id)
        except Exception as e:
            log.exception("Failed building customer_360")
            raise RuntimeError("Gold aggregation failed: customer_360") from e

        # -------------------------------------------------------------------
        # 5. fx_rates_latest (treasury)
        # -------------------------------------------------------------------
        try:
            fx_sub = get_silver_partition("treasury")
            buy_col = F.coalesce(F.col("p_buy"), F.col("p_buy_tt"), F.col("p_buy_notes"))
            sell_col = F.coalesce(F.col("p_sell"), F.col("p_sell_tt"), F.col("p_sell_notes"))
            mid_col = F.coalesce(
                F.col("p_mid").cast("double"),
                (buy_col + sell_col) / 2,
            )
            fx_candidates = (
                fx_sub
                .filter(F.col("p_pair").isNotNull() & F.col("p_pair").rlike(r"^[A-Z]{3}/[A-Z]{3}$"))
                .select(
                    "dt",
                    F.col("p_pair").alias("pair"),
                    buy_col.alias("buy"),
                    sell_col.alias("sell"),
                    mid_col.alias("mid"),
                    F.coalesce(F.col("p_source"), F.lit("SIMULATED_DEALING_DESK")).alias("source"),
                    "event_time",
                    "event_id",
                )
                .filter(F.col("buy").isNotNull() & F.col("sell").isNotNull() & F.col("mid").isNotNull())
            )
            latest_rate = Window.partitionBy("dt", "pair").orderBy(
                F.to_timestamp("event_time").desc_nulls_last(),
                F.col("event_id").desc(),
            )
            g5 = (
                fx_candidates
                .withColumn("_rank", F.row_number().over(latest_rate))
                .filter(F.col("_rank") == 1)
                .select("dt", "pair", "buy", "sell", "mid", "source")
            )
            save_gold_table(g5, "fx_rates_latest", job_id)
        except Exception as e:
            log.exception("Failed building fx_rates_latest")
            raise RuntimeError("Gold aggregation failed: fx_rates_latest") from e

        # -------------------------------------------------------------------
        # 6. fraud_alert_dashboard (fraud_aml)
        # -------------------------------------------------------------------
        try:
            fraud_sub = get_silver_partition("fraud_aml")
            cols = set(fraud_sub.columns)
            severity_col = F.coalesce(F.col("p_severity"), F.lit("LOW")) if "p_severity" in cols else F.lit("LOW")
            top_rule_expr = (
                F.coalesce(F.first("p_rule_id", ignorenulls=True), F.lit("VEL-01")).alias("top_rule")
                if "p_rule_id" in cols
                else F.first(F.lit("VEL-01")).alias("top_rule")
            )
            g6 = (
                fraud_sub
                .groupBy("dt", "hour_of_day", severity_col.alias("severity"))
                .agg(
                    F.countDistinct("p_alert_id").alias("alert_count"),
                    F.sum(F.when(F.col("event_type") == "case_opened", 1).otherwise(0)).alias("case_count"),
                    F.sum(F.when(F.col("event_type") == "str_filed", 1).otherwise(0)).alias("str_count"),
                    top_rule_expr
                )
            )
            save_gold_table(g6, "fraud_alert_dashboard", job_id)
        except Exception as e:
            log.exception("Failed building fraud_alert_dashboard")
            raise RuntimeError("Gold aggregation failed: fraud_alert_dashboard") from e

        # -------------------------------------------------------------------
        # 7. interbank_net_positions (interbank)
        # -------------------------------------------------------------------
        try:
            ib_sub = get_silver_partition("interbank").filter(
                F.col("p_counter_bank").isNotNull()
                & F.col("p_direction").isin("IN", "OUT")
                & F.col("p_amount").isNotNull()
            )
            cols = set(ib_sub.columns)
            bank_col = F.coalesce(F.col("p_counter_bank"), F.lit("COMMERCIAL_BANK")) if "p_counter_bank" in cols else F.lit("COMMERCIAL_BANK")
            dir_col = F.col("p_direction") if "p_direction" in cols else F.lit("OUT")
            amt_col = F.col("p_amount") if "p_amount" in cols else F.lit(0.0)
            g7 = (
                ib_sub
                .groupBy("dt", bank_col.alias("counter_bank"))
                .agg(
                    F.coalesce(F.sum(F.when(dir_col == "OUT", amt_col).otherwise(0)), F.lit(0.0)).cast("decimal(20,2)").alias("cefts_out_total"),
                    F.coalesce(F.sum(F.when(dir_col == "IN", amt_col).otherwise(0)), F.lit(0.0)).cast("decimal(20,2)").alias("cefts_in_total"),
                    (
                        F.coalesce(F.sum(F.when(dir_col == "IN", amt_col).otherwise(0)), F.lit(0.0)) -
                        F.coalesce(F.sum(F.when(dir_col == "OUT", amt_col).otherwise(0)), F.lit(0.0))
                    ).cast("decimal(20,2)").alias("net_position"),
                    F.count("*").alias("txn_count")
                )
            )
            save_gold_table(g7, "interbank_net_positions", job_id)
        except Exception as e:
            log.exception("Failed building interbank_net_positions")
            raise RuntimeError("Gold aggregation failed: interbank_net_positions") from e

        # -------------------------------------------------------------------
        # 8. channel_usage_daily (mobile_flex, internet_banking)
        # -------------------------------------------------------------------
        try:
            digi_sub = get_silver_partition(["mobile_flex", "internet_banking"])
            cols = set(digi_sub.columns)
            feat_col = F.coalesce(F.col("p_feature"), F.col("event_type"), F.lit("general")) if "p_feature" in cols else F.coalesce(F.col("event_type"), F.lit("general"))
            status_col = (
                F.coalesce(F.col("p_status"), F.col("p_result"))
                if "p_status" in cols and "p_result" in cols
                else F.col("p_status") if "p_status" in cols
                else F.col("p_result") if "p_result" in cols
                else F.lit("SUCCESS")
            )
            session_count = (
                F.coalesce(F.sum("p_sessions"), F.lit(0))
                + F.countDistinct(
                    F.when(F.col("p_sessions").isNull(), F.col("p_session_id"))
                )
                if "p_sessions" in cols
                else F.countDistinct("p_session_id")
                if "p_session_id" in cols
                else F.count("*")
            )
            user_count = (
                F.countDistinct("masked_customer_id")
                + F.coalesce(F.sum("p_unique_users"), F.lit(0))
                if "masked_customer_id" in cols and "p_unique_users" in cols
                else F.countDistinct("masked_customer_id")
                if "masked_customer_id" in cols
                else F.sum("p_unique_users")
                if "p_unique_users" in cols
                else F.countDistinct("event_id")
            )
            failure_count = (
                F.coalesce(F.sum("p_failures"), F.lit(0))
                + F.sum(
                    F.when(
                        status_col.isin(
                            "FAILED",
                            "TIMEOUT",
                            "REJECTED",
                            "INSUFFICIENT_FUNDS",
                            "WRONG_PIN",
                            "DEVICE_NOT_BOUND",
                        )
                        | (F.col("event_type") == "app_error"),
                        1,
                    ).otherwise(0)
                )
                if "p_failures" in cols
                else F.sum(
                    F.when(
                        status_col.isin(
                            "FAILED",
                            "TIMEOUT",
                            "REJECTED",
                            "INSUFFICIENT_FUNDS",
                            "WRONG_PIN",
                            "DEVICE_NOT_BOUND",
                        )
                        | (F.col("event_type") == "app_error"),
                        1,
                    ).otherwise(0)
                )
            )
            g8 = (
                digi_sub
                .groupBy("dt", "source_system", feat_col.alias("feature"))
                .agg(
                    session_count.alias("sessions"),
                    user_count.alias("unique_users"),
                    failure_count.alias("failures"),
                )
                .withColumn(
                    "failure_rate",
                    F.when(F.col("sessions") > 0, F.col("failures") / F.col("sessions"))
                    .otherwise(F.lit(0.0))
                    .cast("decimal(5,4)"),
                )
            )
            save_gold_table(g8, "channel_usage_daily", job_id)
        except Exception as e:
            log.exception("Failed building channel_usage_daily")
            raise RuntimeError("Gold aggregation failed: channel_usage_daily") from e

        # -------------------------------------------------------------------
        # 9. lending_portfolio (lending)
        # -------------------------------------------------------------------
        try:
            lend_sub = get_silver_partition("lending")
            loan_snapshot = lend_sub.filter(
                F.col("p_loan_id").isNotNull() & F.col("p_outstanding").isNotNull()
            )
            latest_loan = Window.partitionBy("dt", "p_loan_id").orderBy(
                F.to_timestamp("event_time").desc_nulls_last(),
                F.col("event_id").desc(),
            )
            loan_snapshot = (
                loan_snapshot
                .withColumn("_rank", F.row_number().over(latest_loan))
                .filter(F.col("_rank") == 1)
            )
            prod_col = F.coalesce(F.col("p_product"), F.lit("UNKNOWN"))
            dpd_col = F.coalesce(
                F.col("p_dpd_bucket"),
                F.when(F.col("p_days_past_due") <= 30, "1-30")
                .when(F.col("p_days_past_due") <= 90, "31-90")
                .when(F.col("p_days_past_due") > 90, "90+"),
                F.lit("UNKNOWN"),
            )
            amt_col = F.col("p_outstanding")
            stage_col = F.col("p_stage_ifrs9")
            g9 = (
                loan_snapshot
                .groupBy("dt", prod_col.alias("product"), dpd_col.alias("dpd_bucket"))
                .agg(
                    F.countDistinct("p_loan_id").alias("loan_count"),
                    F.sum(amt_col).cast("decimal(20,2)").alias("total_outstanding"),
                    F.avg(amt_col).cast("decimal(20,2)").alias("avg_outstanding"),
                    F.countDistinct(F.when(stage_col == 1, F.col("p_loan_id"))).alias("stage_1_count"),
                    F.countDistinct(F.when(stage_col == 2, F.col("p_loan_id"))).alias("stage_2_count"),
                    F.countDistinct(F.when(stage_col == 3, F.col("p_loan_id"))).alias("stage_3_count")
                )
            )
            save_gold_table(g9, "lending_portfolio", job_id)
        except Exception as e:
            log.exception("Failed building lending_portfolio")
            raise RuntimeError("Gold aggregation failed: lending_portfolio") from e

        # -------------------------------------------------------------------
        # 10. remittance_inflows (trade_finance)
        # -------------------------------------------------------------------
        try:
            tf_sub = get_silver_partition("trade_finance").filter(
                (F.col("event_type") == "remittance_inward")
                & F.col("p_amount_fcy").isNotNull()
                & F.col("p_amount_lkr").isNotNull()
            )
            country_col = F.coalesce(F.col("p_sender_country"), F.lit("UNKNOWN"))
            curr_col = F.coalesce(F.col("p_currency"), F.lit("UNKNOWN"))
            fcy_col = F.col("p_amount_fcy")
            lkr_col = F.col("p_amount_lkr")
            rate_col = F.col("p_rate")
            g10 = (
                tf_sub
                .groupBy("dt", country_col.alias("sender_country"), curr_col.alias("currency"))
                .agg(
                    F.count("*").alias("txn_count"),
                    F.sum(fcy_col).cast("decimal(20,2)").alias("total_fcy"),
                    F.sum(lkr_col).cast("decimal(20,2)").alias("total_lkr"),
                    F.avg(rate_col).cast("decimal(10,4)").alias("avg_rate")
                )
            )
            save_gold_table(g10, "remittance_inflows", job_id)
        except Exception as e:
            log.exception("Failed building remittance_inflows")
            raise RuntimeError("Gold aggregation failed: remittance_inflows") from e

        duration_ms = int((datetime.datetime.now() - start_time).total_seconds() * 1000)
        log.info("Gold aggregations finished successfully in %d ms", duration_ms)

    except Exception as e:
        log.error("Gold aggregations job failed: %s", e, exc_info=True)
        sys.exit(1)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
