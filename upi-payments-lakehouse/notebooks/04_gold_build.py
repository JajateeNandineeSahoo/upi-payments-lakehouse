# Databricks notebook source
# Phase 4: Silver -> Gold. Star schema, SCD2, fraud alerts, reconciliation, exports.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from pyspark.sql import functions as F
from upi_lakehouse.config import Config
from upi_lakehouse.gold import (build_fact, export_paths, gold_table, reconcile, run_gold)
from upi_lakehouse.silver import silver_table

cfg = Config()
run_gold(spark, cfg)

# COMMAND ----------

# 1. Row counts
for name in ["dim_customer", "dim_merchant", "dim_date", "fact_transactions",
             "merchant_daily", "fraud_alerts", "reconciliation", "recon_summary"]:
    print(name, spark.table(gold_table(cfg, name)).count())

# COMMAND ----------

# 2. SCD2: customers that moved city have two versions. Check the dates.
dim_c = spark.table(gold_table(cfg, "dim_customer"))
movers = dim_c.groupBy("customer_id").count().filter("count > 1").select("customer_id").limit(3)
display(dim_c.join(movers, "customer_id").orderBy("customer_id", "effective_from"))

# COMMAND ----------

# 3. Fact integrity: same rows as Silver, and every row found its dimension versions
fact = spark.table(gold_table(cfg, "fact_transactions"))
print("fact:", fact.count(), "silver:", spark.table(silver_table(cfg, "transactions")).count())
print("null customer_sk:", fact.filter("customer_sk IS NULL").count(),
      "| null merchant_sk:", fact.filter("merchant_sk IS NULL").count())

# COMMAND ----------

# 4. Skew: a few merchants dominate the daily report
display(spark.table(gold_table(cfg, "merchant_daily"))
        .groupBy("merchant_id").agg(F.sum("txn_count").alias("txns")).orderBy(F.desc("txns")).limit(8))

# COMMAND ----------

# 5. Fraud alerts by rule
alerts = spark.table(gold_table(cfg, "fraud_alerts"))
display(alerts.groupBy("fraud_rules").count())
display(alerts.orderBy("customer_id", "event_ts").limit(20))

# COMMAND ----------

# 6. Reconciliation: what do orphan_settlement rows mean?
display(spark.table(gold_table(cfg, "recon_summary")))

# COMMAND ----------

# 7. Read the exports back: Parquet (partitioned) and CSV
paths = export_paths(cfg)
pq = spark.read.parquet(paths["fact_parquet"])
print("parquet rows:", pq.count(), "| partition column present:", "event_date" in pq.columns)
display(dbutils.fs.ls(paths["merchant_daily_csv"]))
csv = spark.read.option("header", True).csv(paths["merchant_daily_csv"])
print("csv rows:", csv.count())

# COMMAND ----------

# 8. Plans (lazy evaluation). The fact build should show BroadcastHashJoin.
#    The reconciliation join starts as SortMergeJoin; with AQE it may be changed at run time.
build_fact(spark.table(silver_table(cfg, "transactions")), dim_c,
           spark.table(gold_table(cfg, "dim_merchant"))).explain(mode="formatted")
reconcile(spark.table(silver_table(cfg, "transactions")),
          spark.table(silver_table(cfg, "settlements"))).explain(mode="formatted")
