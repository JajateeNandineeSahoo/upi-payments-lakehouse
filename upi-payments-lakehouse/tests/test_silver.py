"""Spark tests. They need pyspark (and Java), so they are skipped where it is missing."""
import importlib.util
import sys
import unittest
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

HAS_SPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_SPARK, "pyspark not installed")
class SilverTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.shuffle.partitions", "1").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, rows):
        schema = ("txn_id string, customer_id string, merchant_id string, amount string, "
                  "status string, event_time string, _source_file string, _ingested_at timestamp")
        return self.spark.createDataFrame(rows, schema)

    def test_bad_values_become_null_not_errors(self):
        from upi_lakehouse.silver import type_transactions
        ts = datetime(2026, 1, 1)
        df = self.raw([("T1", "C1", "M1", "abc", "success", "not-a-time", "f", ts)])
        row = type_transactions(df).collect()[0]
        self.assertIsNone(row["amount"])
        self.assertIsNone(row["event_ts"])
        self.assertEqual(row["status"], "SUCCESS")

    def test_keep_latest(self):
        from upi_lakehouse.silver import keep_latest, type_transactions
        df = self.raw([
            ("T1", "C1", "M1", "10", "SUCCESS", "2026-01-01T10:00:00+05:30", "a", datetime(2026, 1, 1)),
            ("T1", "C1", "M1", "10", "SUCCESS", "2026-01-01T10:00:00+05:30", "b", datetime(2026, 1, 3)),
        ])
        out = keep_latest(type_transactions(df), ["txn_id"]).collect()
        self.assertEqual(len(out), 1)
        self.assertEqual(out[0]["_source_file"], "b")

    def test_validation_reasons(self):
        from upi_lakehouse.silver import type_transactions, validate_transactions
        ok_time = "2026-01-01T10:00:00+05:30"
        ts = datetime(2026, 1, 1)
        df = type_transactions(self.raw([
            ("T1", "C1", "M1", "10", "SUCCESS", ok_time, "f", ts),
            ("T2", None, "M1", "10", "SUCCESS", ok_time, "f", ts),
            ("T3", "C1", "M1", "-5", "SUCCESS", ok_time, "f", ts),
            ("T4", "C1", "M9999", "10", "SUCCESS", ok_time, "f", ts),
        ]))
        known = self.spark.createDataFrame([("M1",)], "merchant_id string")
        valid, invalid = validate_transactions(df, known)
        self.assertEqual([r["txn_id"] for r in valid.collect()], ["T1"])
        reasons = {r["txn_id"]: r["_reject_reason"] for r in invalid.collect()}
        self.assertEqual(reasons, {"T2": "missing_customer_id", "T3": "invalid_amount",
                                   "T4": "unknown_merchant"})

    def test_event_date_uses_indian_time(self):
        from upi_lakehouse.silver import type_transactions
        # 00:30 IST on 2 Jan is 19:00 UTC on 1 Jan; the business day is 2 Jan
        df = self.raw([("T1", "C1", "M1", "10", "SUCCESS", "2026-01-02T00:30:00+05:30",
                        "f", datetime(2026, 1, 2))])
        self.assertEqual(str(type_transactions(df).collect()[0]["event_date"]), "2026-01-02")


if __name__ == "__main__":
    unittest.main()
