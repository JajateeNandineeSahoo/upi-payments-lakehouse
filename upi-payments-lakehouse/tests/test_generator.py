import importlib.util
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from upi_lakehouse import generator as g
from upi_lakehouse.config import Config

CFG = Config(n_customers=100, n_merchants=10, txns_per_batch=1000)


class GeneratorTest(unittest.TestCase):
    def test_same_input_same_output(self):
        d = date(2026, 1, 2)
        self.assertEqual(g.transactions(CFG, d, 1), g.transactions(CFG, d, 1))

    def test_contains_planned_problems(self):
        rows = g.transactions(CFG, date(2026, 1, 1), 1)
        self.assertEqual(len(rows) - len({r["txn_id"] for r in rows}), 20)
        self.assertTrue(any(r["customer_id"] is None for r in rows))
        self.assertTrue(any(r["amount"] < 0 for r in rows))
        self.assertTrue(any(r["event_time"] < "2026-01-01" for r in rows))

    def test_schema_changes_on_day_three(self):
        self.assertNotIn("device_type", g.transactions(CFG, date(2026, 1, 2), 1)[0])
        self.assertIn("device_type", g.transactions(CFG, date(2026, 1, 3), 1)[0])

    def test_merchant_skew(self):
        rows = g.transactions(CFG, date(2026, 1, 1), 1)
        hot = sum(r["merchant_id"] in {"M0001", "M0002", "M0003"} for r in rows)
        self.assertGreater(hot / len(rows), 0.35)

    def test_settlements_only_for_valid_successful_payments(self):
        d = date(2026, 1, 1)
        txns = g.transactions(CFG, d, 1)
        ids = {r["txn_id"] for r in txns if r["status"] == "SUCCESS" and r["amount"] > 0}
        s = g.settlements(CFG, d, txns)
        self.assertTrue({r["txn_id"] for r in s} <= ids)
        self.assertLess(len(s), len(ids))

    def test_fraud_burst_is_quick_and_repeated(self):
        from datetime import datetime
        rows = g.fraud_burst(CFG, date(2026, 1, 1))
        by_customer = {}
        for r in rows:
            by_customer.setdefault(r["customer_id"], []).append(datetime.fromisoformat(r["event_time"]))
        self.assertEqual(len(by_customer), CFG.n_fraud_customers)
        for times in by_customer.values():
            self.assertGreaterEqual(len(times), 6)
            self.assertLessEqual((max(times) - min(times)).total_seconds(), 240)

    def test_customers_change_between_days(self):
        a = g.customers(CFG, date(2026, 1, 1))
        b = g.customers(CFG, date(2026, 1, 2))
        self.assertEqual(sum(x["city"] != y["city"] for x, y in zip(a, b)), 2)

    @unittest.skipUnless(importlib.util.find_spec("pyarrow"), "pyarrow not installed")
    def test_write_day(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = g.write_day(CFG, tmp, date(2026, 1, 1))
            self.assertEqual(len(paths), 7)
            self.assertEqual(sum(p.endswith(".parquet") for p in paths), 2)
            self.assertEqual(sum(p.endswith(".csv") for p in paths), 5)


if __name__ == "__main__":
    unittest.main()
