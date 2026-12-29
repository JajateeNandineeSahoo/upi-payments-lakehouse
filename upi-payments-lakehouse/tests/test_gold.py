"""Spark tests. They need pyspark (and Java), so they are skipped where it is missing."""
import importlib.util
import sys
import unittest
from datetime import date, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_SPARK, "pyspark not installed")
class GoldTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.shuffle.partitions", "1").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_scd2_versions_and_dates(self):
        from upi_lakehouse.gold import build_scd2
        df = self.spark.createDataFrame([
            ("C1", "A", "Pune", date(2026, 1, 1)),
            ("C1", "A", "Pune", date(2026, 1, 2)),   # unchanged: must not create a version
            ("C1", "A", "Delhi", date(2026, 1, 3)),
        ], "customer_id string, name string, city string, updated_date date")
        rows = build_scd2(df, "customer_id", ["name", "city"], "customer_sk") \
            .orderBy("effective_from").collect()
        self.assertEqual(len(rows), 2)
        self.assertEqual(str(rows[0]["effective_from"]), "1900-01-01")
        self.assertEqual(str(rows[0]["effective_to"]), "2026-01-03")
        self.assertFalse(rows[0]["is_current"])
        self.assertEqual(str(rows[1]["effective_from"]), "2026-01-03")
        self.assertEqual(str(rows[1]["effective_to"]), "9999-12-31")
        self.assertTrue(rows[1]["is_current"])

    def test_fact_uses_dimension_version_valid_on_event_date(self):
        from pyspark.sql import functions as F
        from upi_lakehouse.gold import build_fact, build_scd2
        dim_c = build_scd2(self.spark.createDataFrame([
            ("C1", "A", "Pune", date(2026, 1, 1)), ("C1", "A", "Delhi", date(2026, 1, 3)),
        ], "customer_id string, name string, city string, updated_date date"),
            "customer_id", ["name", "city"], "customer_sk")
        dim_m = build_scd2(self.spark.createDataFrame([
            ("M1", "Shop", "food", "Pune", date(2026, 1, 1)),
        ], "merchant_id string, merchant_name string, category string, city string, updated_date date"),
            "merchant_id", ["merchant_name", "category", "city"], "merchant_sk")
        txn = self.spark.createDataFrame([
            ("T1", "C1", "M1", date(2026, 1, 2)), ("T2", "C1", "M1", date(2026, 1, 3)),
        ], "txn_id string, customer_id string, merchant_id string, event_date date") \
            .withColumn("amount", F.lit(10).cast("decimal(12,2)")) \
            .withColumn("status", F.lit("SUCCESS")) \
            .withColumn("event_ts", F.lit(datetime(2026, 1, 2)).cast("timestamp")) \
            .withColumn("device_type", F.lit(None).cast("string"))
        fact = {r["txn_id"]: r["customer_sk"] for r in build_fact(txn, dim_c, dim_m).collect()}
        versions = {str(r["effective_from"]): r["customer_sk"] for r in dim_c.collect()}
        self.assertEqual(fact["T1"], versions["1900-01-01"])
        self.assertEqual(fact["T2"], versions["2026-01-03"])

    def test_reconcile_statuses(self):
        from upi_lakehouse.gold import reconcile
        txn = self.spark.createDataFrame([
            ("T1", "SUCCESS", 10.0, date(2026, 1, 1)), ("T2", "SUCCESS", 10.0, date(2026, 1, 1)),
            ("T3", "SUCCESS", 10.0, date(2026, 1, 1)), ("T4", "FAILED", 10.0, date(2026, 1, 1)),
        ], "txn_id string, status string, amount double, event_date date")
        settle = self.spark.createDataFrame([
            ("T1", 10.0, date(2026, 1, 2)), ("T2", 15.0, date(2026, 1, 2)), ("T9", 7.0, date(2026, 1, 2)),
        ], "txn_id string, settled_amount double, settlement_date date")
        out = {r["txn_id"]: r["recon_status"] for r in reconcile(txn, settle).collect()}
        self.assertEqual(out, {"T1": "matched", "T2": "amount_mismatch",
                               "T3": "unsettled", "T9": "orphan_settlement"})

    def test_fraud_rules(self):
        from upi_lakehouse.gold import fraud_alerts
        rows = [(f"T{i}", "C1", "M1", 100.0, datetime(2026, 1, 1, 10, 0, i * 30)) for i in range(6)]
        rows.append(("T9", "C2", "M1", 20000.0, datetime(2026, 1, 1, 12, 0, 0)))
        df = self.spark.createDataFrame(rows, "txn_id string, customer_id string, merchant_id string, "
                                              "amount double, event_ts timestamp")
        out = {r["txn_id"]: r["fraud_rules"] for r in fraud_alerts(df).collect()}
        self.assertEqual(out, {"T4": "velocity", "T5": "velocity", "T9": "high_value"})


if __name__ == "__main__":
    unittest.main()
