# Databricks notebook source
# Plays the role of the source systems: drops one day of files into the landing volume.

# COMMAND ----------

import os, sys
from datetime import date
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config
from upi_lakehouse.generator import write_day

dbutils.widgets.text("run_date", "2026-01-01")
cfg = Config()
run_date = date.fromisoformat(dbutils.widgets.get("run_date"))

for path in write_day(cfg, cfg.landing_path, run_date):
    print(path)

# COMMAND ----------

# Explore both source formats
txn = spark.read.option("header", True).option("inferSchema", True).csv(f"{cfg.landing_path}/transactions/")
mer = spark.read.parquet(f"{cfg.landing_path}/merchants/")
txn.printSchema(); mer.printSchema()
print("rows:", txn.count(), "| distinct txn_id:", txn.select("txn_id").distinct().count())

# COMMAND ----------

# Skew check: a few merchants dominate
txn.groupBy("merchant_id").count().orderBy("count", ascending=False).show(5)
