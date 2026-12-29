"""Silver layer: typed, deduplicated, validated data. Rejected rows go to quarantine.

Order for transactions: type -> deduplicate -> validate -> split.
Writes use MERGE on the business key, so rerunning a job never creates duplicates.
"""
from datetime import datetime, timezone

from pyspark.sql import DataFrame, Row, Window
from pyspark.sql import functions as F

from .bronze import bronze_table
from .config import Config

VALID_STATUSES = ["SUCCESS", "FAILED", "PENDING"]
LOCAL_TZ = "Asia/Kolkata"  # business day = Indian time; Spark serverless sessions run in UTC

SILVER_TXN_COLS = ["txn_id", "customer_id", "merchant_id", "amount", "status",
                   "event_ts", "event_date", "device_type", "_source_file", "_ingested_at"]
QUARANTINE_COLS = SILVER_TXN_COLS + ["amount_raw", "event_time_raw", "_reject_reason"]


def silver_table(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.{cfg.schema}.silver_{name}"


def quarantine_table(cfg: Config, name: str = "transactions") -> str:
    return f"{cfg.catalog}.{cfg.schema}.quarantine_{name}"


def metrics_table(cfg: Config) -> str:
    return f"{cfg.catalog}.{cfg.schema}.dq_run_metrics"


# ---------- typing ----------
# try_cast returns NULL for bad input. A plain cast() would stop the whole job,
# because serverless compute runs with ANSI mode on.

def type_transactions(df: DataFrame) -> DataFrame:
    device = F.col("device_type") if "device_type" in df.columns else F.lit(None).cast("string")
    event_ts = F.expr("try_cast(event_time as timestamp)")
    return df.select(
        F.trim("txn_id").alias("txn_id"),
        F.trim("customer_id").alias("customer_id"),
        F.trim("merchant_id").alias("merchant_id"),
        F.expr("try_cast(amount as decimal(12,2))").alias("amount"),
        F.upper(F.trim("status")).alias("status"),
        event_ts.alias("event_ts"),
        F.to_date(F.from_utc_timestamp(event_ts, LOCAL_TZ)).alias("event_date"),
        device.alias("device_type"),
        F.col("amount").alias("amount_raw"),
        F.col("event_time").alias("event_time_raw"),
        "_source_file", "_ingested_at",
    )


def type_customers(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("name").alias("name"),
        F.trim("city").alias("city"),
        F.expr("try_cast(updated_date as date)").alias("updated_date"),
        "_source_file", "_ingested_at",
    ).filter(F.col("customer_id").isNotNull() & F.col("updated_date").isNotNull())


def type_merchants(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("merchant_id").alias("merchant_id"),
        F.trim("merchant_name").alias("merchant_name"),
        F.trim("category").alias("category"),
        F.trim("city").alias("city"),
        F.expr("try_cast(updated_date as date)").alias("updated_date"),
        "_source_file", "_ingested_at",
    ).filter(F.col("merchant_id").isNotNull() & F.col("updated_date").isNotNull())


def type_settlements(df: DataFrame) -> DataFrame:
    return df.select(
        F.trim("settlement_id").alias("settlement_id"),
        F.trim("txn_id").alias("txn_id"),
        F.expr("try_cast(settled_amount as decimal(12,2))").alias("settled_amount"),
        F.expr("try_cast(settlement_date as date)").alias("settlement_date"),
        "_source_file", "_ingested_at",
    ).filter(F.col("txn_id").isNotNull())


# ---------- deduplication and validation ----------

def keep_latest(df: DataFrame, key_cols: list[str], order_col: str = "_ingested_at") -> DataFrame:
    """One row per key: the most recently ingested. A window needs a shuffle by key."""
    w = Window.partitionBy(*key_cols).orderBy(F.col(order_col).desc(), F.col("_source_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")


def validate_transactions(df: DataFrame, known_merchants: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid, invalid). Invalid rows carry a comma-separated _reject_reason."""
    # The merchant list is small, so broadcast it: no shuffle of the big side.
    merchants = F.broadcast(known_merchants.select("merchant_id").distinct()
                            .withColumn("_known", F.lit(True)))
    reasons = F.concat_ws(
        ",",
        F.when(F.col("customer_id").isNull(), F.lit("missing_customer_id")),
        F.when(F.col("amount").isNull() | (F.col("amount") <= 0), F.lit("invalid_amount")),
        F.when(F.col("event_ts").isNull(), F.lit("invalid_event_time")),
        F.when(F.col("status").isNull() | ~F.col("status").isin(VALID_STATUSES), F.lit("invalid_status")),
        F.when(F.col("_known").isNull(), F.lit("unknown_merchant")),
    )
    flagged = (df.join(merchants, "merchant_id", "left")
                 .withColumn("_reject_reason", reasons).drop("_known"))
    valid = flagged.filter(F.col("_reject_reason") == "")
    invalid = flagged.filter(F.col("_reject_reason") != "")
    return valid, invalid


# ---------- writing ----------

def upsert(spark, df: DataFrame, table: str, keys: list[str]) -> None:
    """Insert rows whose key is new; existing keys are left alone (safe to rerun)."""
    if not spark.catalog.tableExists(table):
        df.limit(0).write.format("delta").saveAsTable(table)
    df.createOrReplaceTempView("_upsert_src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"MERGE INTO {table} t USING _upsert_src s ON {on} "
              f"WHEN NOT MATCHED THEN INSERT *")


def build_transactions(spark, cfg: Config):
    """Return (deduped, valid, invalid) DataFrames. Nothing runs until an action."""
    typed = type_transactions(spark.table(bronze_table(cfg, "transactions")))
    deduped = keep_latest(typed, ["txn_id"])
    known = spark.table(bronze_table(cfg, "merchants"))
    valid, invalid = validate_transactions(deduped, known)
    return typed, deduped, valid, invalid


def run_silver(spark, cfg: Config) -> None:
    typed, deduped, valid, invalid = build_transactions(spark, cfg)

    # Each count() is a separate Spark job. cache() is not available on serverless.
    bronze_n, dedup_n = typed.count(), deduped.count()
    valid_n, invalid_n = valid.count(), invalid.count()

    upsert(spark, valid.select(*SILVER_TXN_COLS),
           silver_table(cfg, "transactions"), ["txn_id"])
    upsert(spark, invalid.select(*QUARANTINE_COLS).withColumn("_quarantined_at", F.current_timestamp()),
           quarantine_table(cfg), ["txn_id"])

    upsert(spark, keep_latest(type_customers(spark.table(bronze_table(cfg, "customers"))),
                              ["customer_id", "updated_date"]),
           silver_table(cfg, "customers"), ["customer_id", "updated_date"])
    upsert(spark, keep_latest(type_merchants(spark.table(bronze_table(cfg, "merchants"))),
                              ["merchant_id", "updated_date"]),
           silver_table(cfg, "merchants"), ["merchant_id", "updated_date"])
    upsert(spark, keep_latest(type_settlements(spark.table(bronze_table(cfg, "settlements"))),
                              ["txn_id"]),
           silver_table(cfg, "settlements"), ["txn_id"])

    spark.createDataFrame([Row(
        run_at=datetime.now(timezone.utc), table_name="transactions",
        bronze_rows=bronze_n, duplicates_removed=bronze_n - dedup_n,
        valid_rows=valid_n, quarantined_rows=invalid_n,
    )]).write.mode("append").saveAsTable(metrics_table(cfg))
