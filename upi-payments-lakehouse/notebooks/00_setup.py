# Databricks notebook source
# Creates the schema and the landing volume. Safe to run again.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config

cfg = Config()
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{cfg.schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cfg.catalog}.{cfg.schema}.{cfg.volume}")
print(cfg.landing_path)
