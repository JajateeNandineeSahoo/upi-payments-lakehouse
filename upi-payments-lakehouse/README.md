# UPI Payments Lakehouse

A learning project: an incremental data pipeline on Databricks using only PySpark and Delta Lake.
All data is synthetic. Cloud services (S3, IAM) are a later extension.

## Status
- [x] Phase 1: setup and data generator
- [x] Phase 2: Bronze (Auto Loader, Delta Lake, schema evolution)
- [x] Phase 3: Silver (typing, deduplication, validation, quarantine, broadcast join)
- [x] Phase 4: Gold (star schema, SCD2, fraud rules, reconciliation, Parquet/CSV exports)
- [ ] Phase 5: Spark performance lab (skew, AQE, partitioning, Spark UI; runs locally and on Databricks)
- [ ] Phase 6: orchestration, testing, CI/CD, documentation

## Formats
| Data | Source format | Target format |
|---|---|---|
| transactions | CSV (batches) | Bronze/Silver Delta, Gold fact exported as partitioned Parquet |
| customers | CSV (daily snapshot) | Silver Delta, SCD2 dimension |
| merchants | Parquet (daily snapshot) | Silver Delta, SCD2 dimension |
| settlements | Parquet (daily) | Reconciliation table, exported as Parquet |
| fraud and daily reports | Gold tables | CSV export for business users |

## Built-in problems
Duplicates, null keys, negative amounts, unknown merchants, late events, a new column from day 3,
changing customer and merchant attributes, unsettled payments, and skewed traffic (a few hot merchants).

## Spark topic coverage
| Topic | Where it is practised |
|---|---|
| Architecture, driver and executors | Phase 5: explain a real run in the Spark UI (local PySpark) |
| DataFrame API, transformations, lazy evaluation | Phases 2 to 4; compare `explain()` before and after actions |
| Jobs, stages, tasks | Phase 5: map each Spark UI stage to a line of code |
| Shuffle | Joins, `groupBy` and `distinct` in Silver and Gold; measure shuffle read/write |
| repartition vs coalesce | Phase 5: output file sizes when writing Parquet and Delta |
| Joins and broadcast joins | Transactions with merchants (broadcast) and with settlements (sort-merge) |
| Data skew | Hot merchants: observe a slow task, fix with salting and AQE |
| AQE | Phase 5: AQE on vs off, skew join and partition coalescing |

## Silver rules
| Rule | Rejected rows get reason |
|---|---|
| customer_id present | `missing_customer_id` |
| amount is a number and > 0 | `invalid_amount` |
| event_time parses | `invalid_event_time` |
| status is SUCCESS, FAILED or PENDING | `invalid_status` |
| merchant exists in merchants | `unknown_merchant` |

Duplicates (same `txn_id`) are removed first, keeping the latest ingested copy. Rejected rows are written to
`quarantine_transactions`, and each run records counts in `dq_run_metrics`. Writes use MERGE on the business key.
Known limitation: a quarantined row is not re-evaluated automatically if missing reference data arrives later.

## Gold tables
| Table | Purpose |
|---|---|
| `gold_dim_customer`, `gold_dim_merchant` | SCD Type 2 dimensions, built from the Silver snapshot history |
| `gold_dim_date` | Calendar dimension |
| `gold_fact_transactions` | One row per valid transaction, linked to the dimension versions valid on the event date |
| `gold_merchant_daily` | Daily merchant KPIs: transactions, success rate, GMV, average ticket |
| `gold_fraud_alerts` | Velocity rule (5+ payments in 10 minutes) and high-value rule (10,000 or more) |
| `gold_reconciliation`, `gold_recon_summary` | Successful payments compared with the bank settlement file |

Exports go to the `exports` volume: the fact table as Parquet partitioned by `event_date`, and the
merchant, reconciliation and fraud reports as CSV.

## Serverless constraints
Databricks Free Edition is serverless-only. There the Spark UI is replaced by the query profile,
RDD APIs and `sparkContext` are unavailable, and only a few Spark settings can be changed
(for example `spark.sql.shuffle.partitions`, but not AQE). So Phase 5 runs the same generator
data through local PySpark, where the Spark UI and AQE switches exist, and compares the result with
the query profile on Databricks.

## Run
1. Run `notebooks/00_setup.py`.
2. Run `notebooks/01_generate_data.py` with `run_date` = 2026-01-01, then 2026-01-02 and 2026-01-03.
3. Run `notebooks/02_bronze_ingest.py` after each generator run. Use `99_reset_bronze.py` to start Bronze over.
4. Run `notebooks/03_silver_transform.py`. Use `98_reset_silver.py` to rebuild Silver.
5. Run `notebooks/04_gold_build.py`. Use `97_reset_gold.py` to rebuild Gold.

Tests: `python -m unittest discover tests`
