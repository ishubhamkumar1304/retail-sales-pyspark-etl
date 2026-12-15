import json
import tempfile
import unittest
from pathlib import Path

from pyspark.sql import SparkSession
from pipeline import ROOT, run


class PipelineTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (SparkSession.builder.master("local[2]").appName("RetailETLTest")
                     .config("spark.sql.shuffle.partitions", "2")
                     .config("spark.ui.enabled", "false").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_demo_quarantine_and_reconciliation(self):
        with tempfile.TemporaryDirectory() as temp:
            result = run(self.spark, ROOT / "data/orders.csv", ROOT / "data/products.csv", Path(temp))
            report = json.loads((result / "run.json").read_text())
            self.assertEqual((report["input_rows"], report["accepted_rows"], report["rejected_rows"]), (11, 4, 7))
            self.assertEqual(report["report_revenue"], "8693.00")
            self.assertTrue(report["count_balanced"] and report["report_count_balanced"] and report["revenue_balanced"])
            self.assertEqual(report["reason_counts"], {
                "MISSING_ORDER_ID": 1, "DUPLICATE_ORDER_ID": 2, "INVALID_DATE": 1,
                "UNKNOWN_PRODUCT": 1, "INVALID_PRICE": 1, "INVALID_QUANTITY": 1,
            })

    def test_bad_catalog_fails_without_publishing_tables(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            products = root / "bad-products.csv"
            products.write_text("product_id,category\nP01,Electronics\nP01,Home\n", encoding="utf-8")
            output = root / "runs"
            with self.assertRaisesRegex(ValueError, "unique"):
                run(self.spark, ROOT / "data/orders.csv", products, output)
            [failure] = list(output.iterdir())
            self.assertEqual(json.loads(failure.read_text())["status"], "failed")


if __name__ == "__main__":
    unittest.main()
