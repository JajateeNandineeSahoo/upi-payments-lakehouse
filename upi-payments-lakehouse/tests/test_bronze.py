import importlib.util
import sys
import tempfile
import unittest
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from upi_lakehouse import bronze, generator
from upi_lakehouse.config import Config


class BronzeConfigTest(unittest.TestCase):
    def test_every_source_has_a_supported_format(self):
        self.assertEqual(set(bronze.SOURCES),
                         {"transactions", "customers", "merchants", "settlements"})
        self.assertTrue(set(bronze.SOURCES.values()) <= {"csv", "parquet"})

    def test_names_and_paths(self):
        cfg = Config()
        self.assertEqual(bronze.bronze_table(cfg, "merchants"), "workspace.upi.bronze_merchants")
        self.assertTrue(bronze.checkpoint_path(cfg, "merchants").startswith(cfg.landing_path))

    @unittest.skipUnless(importlib.util.find_spec("pyarrow"), "pyarrow not installed")
    def test_sources_match_generator_output(self):
        cfg = Config(n_customers=20, n_merchants=5, txns_per_batch=50)
        with tempfile.TemporaryDirectory() as tmp:
            for p in generator.write_day(cfg, tmp, date(2026, 1, 1)):
                path = Path(p)
                self.assertEqual(bronze.SOURCES[path.parent.name], path.suffix.lstrip("."))


if __name__ == "__main__":
    unittest.main()
