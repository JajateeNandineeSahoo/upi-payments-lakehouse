# Databricks notebook source
# Phase 2: load the landing files into Bronze Delta tables with Auto Loader.
# Run this after every run of 01_generate_data. It only reads files it has not seen.

# COMMAND ----------

import os, sys
sys.path.append(os.path.abspath("../src"))
from upi_lakehouse.config import Config
from upi_lakehouse.bronze import SOURCES, bronze_table, ingest_all

cfg = Config()
ingest_all(spark, cfg)

# COMMAND ----------

# 1. Row counts per table and per source file
for name in SOURCES:
    print(name, spark.table(bronze_table(cfg, name)).count())

display(
    spark.table(bronze_table(cfg, "transactions"))
    .groupBy("_source_file").count().orderBy("_source_file")
)

# COMMAND ----------

# 2. Schema: after day 3 is loaded, device_type is a new column. Why is `amount` a string?
spark.table(bronze_table(cfg, "transactions")).printSchema()

# COMMAND ----------

# 3. Delta transaction log: one version per write
display(spark.sql(f"DESCRIBE HISTORY {bronze_table(cfg, 'transactions')}"))

# COMMAND ----------

# 4. Idempotency: run ingest_all again. The counts above must not change,
#    because the checkpoint remembers which files were processed.
ingest_all(spark, cfg)
print(spark.table(bronze_table(cfg, "transactions")).count())

# COMMAND ----------

# 5. Time travel: read the table as it was after the first write
display(spark.sql(f"SELECT COUNT(*) AS rows_v0 FROM {bronze_table(cfg, 'transactions')} VERSION AS OF 0"))
