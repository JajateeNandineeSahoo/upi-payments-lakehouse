"""Gold layer: star schema, SCD Type 2 dimensions, fraud alerts, reconciliation, exports.

Gold tables are rebuilt from Silver on every run (overwrite). That is deterministic and safe to
rerun because Silver keeps the full history. Very large facts would be loaded incrementally instead.
"""
from datetime import date, timedelta

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .config import Config
from .silver import silver_table

OPEN_END = "9999-12-31"
FIRST_START = "1900-01-01"  # the first version of a dimension row covers all earlier dates


def gold_table(cfg: Config, name: str) -> str:
    return f"{cfg.catalog}.{cfg.schema}.gold_{name}"


# ---------- dimensions ----------

def build_scd2(df: DataFrame, key: str, attrs: list[str], sk_name: str) -> DataFrame:
    """SCD Type 2 from a history of snapshots (one row per key and updated_date).

    A new version starts only when a tracked attribute changes. Dates are [effective_from, effective_to).
    """
    w = Window.partitionBy(key).orderBy("updated_date")
    attr_hash = F.xxhash64(*[F.coalesce(F.col(a).cast("string"), F.lit("")) for a in attrs])
    changes = (
        df.withColumn("_h", attr_hash)
          .withColumn("_prev_h", F.lag("_h").over(w))
          .filter(F.col("_prev_h").isNull() | (F.col("_h") != F.col("_prev_h")))
    )
    versions = (
        changes.withColumn("_next_from", F.lead("updated_date").over(w))
               .withColumn("_is_first", F.row_number().over(w) == 1)
               .withColumn("effective_from", F.when(F.col("_is_first"), F.to_date(F.lit(FIRST_START)))
                                              .otherwise(F.col("updated_date")))
               .withColumn("effective_to", F.coalesce(F.col("_next_from"), F.to_date(F.lit(OPEN_END))))
               .withColumn("is_current", F.col("_next_from").isNull())
               .withColumn(sk_name, F.xxhash64(F.col(key), F.col("effective_from").cast("string")))
    )
    return versions.select(sk_name, key, *attrs, "effective_from", "effective_to", "is_current")


def build_dim_date(spark, start: date, end: date) -> DataFrame:
    days = spark.sql(f"SELECT explode(sequence(DATE'{start}', DATE'{end}')) AS date")
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "EEEE").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


# ---------- fact ----------

def build_fact(txn: DataFrame, dim_customer: DataFrame, dim_merchant: DataFrame) -> DataFrame:
    """One row per valid transaction, pointing at the dimension versions valid on the event date."""
    t = txn.alias("t")
    c = F.broadcast(dim_customer.select("customer_id", "customer_sk", "effective_from", "effective_to").alias("c"))
    m = F.broadcast(dim_merchant.select("merchant_id", "merchant_sk", "effective_from", "effective_to").alias("m"))
    joined = (
        t.join(c, (F.col("t.customer_id") == F.col("c.customer_id"))
                  & (F.col("t.event_date") >= F.col("c.effective_from"))
                  & (F.col("t.event_date") < F.col("c.effective_to")), "left")
         .join(m, (F.col("t.merchant_id") == F.col("m.merchant_id"))
                  & (F.col("t.event_date") >= F.col("m.effective_from"))
                  & (F.col("t.event_date") < F.col("m.effective_to")), "left")
    )
    return joined.select(
        F.col("t.txn_id").alias("txn_id"),
        F.col("c.customer_sk").alias("customer_sk"),
        F.col("m.merchant_sk").alias("merchant_sk"),
        F.date_format("t.event_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("t.event_date").alias("event_date"),
        F.col("t.amount").alias("amount"),
        F.col("t.status").alias("status"),
        F.col("t.event_ts").alias("event_ts"),
        F.col("t.device_type").alias("device_type"),
    )


# ---------- reports ----------

def merchant_daily(fact: DataFrame, dim_merchant: DataFrame) -> DataFrame:
    m = F.broadcast(dim_merchant.select("merchant_sk", "merchant_id", "merchant_name", "category"))
    success = F.col("status") == "SUCCESS"
    agg = (
        fact.join(m, "merchant_sk")
            .groupBy("event_date", "merchant_id", "merchant_name", "category")
            .agg(F.count("*").alias("txn_count"),
                 F.sum(F.when(success, 1).otherwise(0)).alias("success_count"),
                 F.sum(F.when(success, F.col("amount")).otherwise(F.lit(0))).alias("gmv"))
    )
    return (agg.withColumn("success_rate", F.round(F.col("success_count") / F.col("txn_count"), 4))
               .withColumn("avg_ticket", F.when(F.col("success_count") > 0,
                                                F.round(F.col("gmv") / F.col("success_count"), 2))))


def fraud_alerts(txn: DataFrame, window_seconds: int = 600, velocity_threshold: int = 5,
                 high_value: int = 10000) -> DataFrame:
    """Rule 1 velocity: N or more payments by one customer within the window.
    Rule 2 high value: a single payment at or above the limit."""
    w = (Window.partitionBy("customer_id").orderBy(F.col("event_ts").cast("long"))
               .rangeBetween(-window_seconds, 0))
    scored = txn.withColumn("txns_in_window", F.count("txn_id").over(w))
    rules = F.concat_ws(
        ",",
        F.when(F.col("txns_in_window") >= velocity_threshold, F.lit("velocity")),
        F.when(F.col("amount") >= high_value, F.lit("high_value")),
    )
    return (scored.withColumn("fraud_rules", rules).filter(F.col("fraud_rules") != "")
                  .select("txn_id", "customer_id", "merchant_id", "amount", "event_ts",
                          "txns_in_window", "fraud_rules"))


def reconcile(txn: DataFrame, settlements: DataFrame) -> DataFrame:
    """Compare successful payments with the bank settlement file (large table joined with large table)."""
    t = txn.filter(F.col("status") == "SUCCESS").select(
        "txn_id", "event_date", F.col("amount").alias("txn_amount"))
    s = settlements.select("txn_id", "settled_amount", "settlement_date")
    status = (
        F.when(F.col("txn_amount").isNull(), "orphan_settlement")
         .when(F.col("settled_amount").isNull(), "unsettled")
         .when(F.col("txn_amount") != F.col("settled_amount"), "amount_mismatch")
         .otherwise("matched")
    )
    return (t.join(s, "txn_id", "full_outer")
             .withColumn("recon_status", status)
             .withColumn("amount_diff", F.col("settled_amount") - F.col("txn_amount")))


def recon_summary(recon: DataFrame) -> DataFrame:
    return (recon.groupBy("recon_status")
                 .agg(F.count("*").alias("rows"),
                      F.sum("txn_amount").alias("txn_amount"),
                      F.sum("settled_amount").alias("settled_amount"))
                 .orderBy("recon_status"))


# ---------- runner ----------

def _save(df: DataFrame, table: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


def export_paths(cfg: Config) -> dict[str, str]:
    return {
        "fact_parquet": f"{cfg.export_path}/parquet/fact_transactions",
        "merchant_daily_csv": f"{cfg.export_path}/csv/merchant_daily",
        "recon_summary_csv": f"{cfg.export_path}/csv/recon_summary",
        "fraud_alerts_csv": f"{cfg.export_path}/csv/fraud_alerts",
    }


def run_exports(spark, cfg: Config) -> None:
    paths = export_paths(cfg)
    # Parquet for downstream engines: one folder per event_date. repartition("event_date") first, so
    # each date's rows are in one task and give one file per date (without it, every task writes a
    # small file into every date folder).
    (spark.table(gold_table(cfg, "fact_transactions")).repartition("event_date")
          .write.mode("overwrite").partitionBy("event_date").parquet(paths["fact_parquet"]))
    # CSV reports for business users: small, so coalesce(1) gives a single file (no shuffle).
    for table, key in [("merchant_daily", "merchant_daily_csv"), ("recon_summary", "recon_summary_csv"),
                       ("fraud_alerts", "fraud_alerts_csv")]:
        (spark.table(gold_table(cfg, table)).coalesce(1)
              .write.mode("overwrite").option("header", True).csv(paths[key]))


def run_gold(spark, cfg: Config) -> None:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.{cfg.schema}.{cfg.export_volume}")

    _save(build_scd2(spark.table(silver_table(cfg, "customers")), "customer_id",
                     ["name", "city"], "customer_sk"), gold_table(cfg, "dim_customer"))
    _save(build_scd2(spark.table(silver_table(cfg, "merchants")), "merchant_id",
                     ["merchant_name", "category", "city"], "merchant_sk"), gold_table(cfg, "dim_merchant"))
    _save(build_dim_date(spark, cfg.start_date, cfg.start_date + timedelta(days=365)),
          gold_table(cfg, "dim_date"))

    txn = spark.table(silver_table(cfg, "transactions"))
    dim_c, dim_m = spark.table(gold_table(cfg, "dim_customer")), spark.table(gold_table(cfg, "dim_merchant"))
    _save(build_fact(txn, dim_c, dim_m), gold_table(cfg, "fact_transactions"))

    fact = spark.table(gold_table(cfg, "fact_transactions"))
    _save(merchant_daily(fact, dim_m), gold_table(cfg, "merchant_daily"))
    _save(fraud_alerts(txn), gold_table(cfg, "fraud_alerts"))

    recon = reconcile(txn, spark.table(silver_table(cfg, "settlements")))
    _save(recon, gold_table(cfg, "reconciliation"))
    _save(recon_summary(spark.table(gold_table(cfg, "reconciliation"))), gold_table(cfg, "recon_summary"))

    run_exports(spark, cfg)
