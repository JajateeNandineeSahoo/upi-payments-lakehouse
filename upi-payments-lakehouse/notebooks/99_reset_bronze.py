# Databricks notebook source
# Start Bronze again from scratch: drops the tables and deletes the checkpoints.
# The landing files are NOT touched.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config
from upi_lakehouse.bronze import SOURCES, bronze_table, checkpoint_path

cfg = Config()
for name in SOURCES:
    spark.sql(f"DROP TABLE IF EXISTS {bronze_table(cfg, name)}")
    dbutils.fs.rm(checkpoint_path(cfg, name), True)
print("Bronze reset")
