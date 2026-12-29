# Databricks notebook source
# Drops all Silver tables, the quarantine table and the metrics table. Bronze is not touched.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config
from upi_lakehouse.silver import metrics_table, quarantine_table, silver_table

cfg = Config()
for name in ["transactions", "customers", "merchants", "settlements"]:
    spark.sql(f"DROP TABLE IF EXISTS {silver_table(cfg, name)}")
spark.sql(f"DROP TABLE IF EXISTS {quarantine_table(cfg)}")
spark.sql(f"DROP TABLE IF EXISTS {metrics_table(cfg)}")
print("Silver reset")
