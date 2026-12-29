# Databricks notebook source
# Phase 3: Bronze -> Silver. Type, deduplicate, validate, quarantine.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from pyspark.sql import functions as F
from upi_lakehouse.config import Config
from upi_lakehouse.silver import (build_transactions, metrics_table, quarantine_table,
                                  run_silver, silver_table)

cfg = Config()
run_silver(spark, cfg)

# COMMAND ----------

# 1. Row counts
for name in ["transactions", "customers", "merchants", "settlements"]:
    print(name, spark.table(silver_table(cfg, name)).count())
print("quarantine", spark.table(quarantine_table(cfg)).count())

# COMMAND ----------

# 2. Why were rows rejected?
display(spark.table(quarantine_table(cfg)).groupBy("_reject_reason").count().orderBy(F.desc("count")))

# COMMAND ----------

# 3. Silver must have exactly one row per txn_id
t = spark.table(silver_table(cfg, "transactions"))
print(t.count(), t.select("txn_id").distinct().count())

# COMMAND ----------

# 4. Late events: event_date can be earlier than the day the file arrived
display(t.groupBy("event_date").count().orderBy("event_date"))

# COMMAND ----------

# 5. Lazy evaluation: building the DataFrames ran nothing. explain() shows the plan.
#    Find BroadcastHashJoin (merchant check) and Window (deduplication) in the output.
_, _, valid, _ = build_transactions(spark, cfg)
valid.explain(mode="formatted")

# COMMAND ----------

# 6. Data quality metrics, one row per run
display(spark.table(metrics_table(cfg)).orderBy(F.desc("run_at")))

# COMMAND ----------

# 7. Idempotency: run again. Table counts must not change.
run_silver(spark, cfg)
print(spark.table(silver_table(cfg, "transactions")).count())
