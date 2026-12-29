# Databricks notebook source
# Drops all Gold tables and deletes the exports. Bronze and Silver are not touched.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config
from upi_lakehouse.gold import gold_table

cfg = Config()
for name in ["dim_customer", "dim_merchant", "dim_date", "fact_transactions", "merchant_daily",
             "fraud_alerts", "reconciliation", "recon_summary"]:
    spark.sql(f"DROP TABLE IF EXISTS {gold_table(cfg, name)}")
for folder in ["parquet", "csv"]:
    dbutils.fs.rm(f"{cfg.export_path}/{folder}", True)
print("Gold reset")
