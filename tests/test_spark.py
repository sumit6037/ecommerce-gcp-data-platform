import importlib.util
import unittest
from decimal import Decimal


@unittest.skipUnless(importlib.util.find_spec("pyspark"), "Install .[spark] and Java 17 to run local Spark tests")
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from pyspark.sql import SparkSession
        cls.spark = SparkSession.builder.master("local[2]").appName("commerce-tests").config("spark.ui.enabled", "false").getOrCreate()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_deduplication_timestamp_ties_and_out_of_order_updates(self):
        from commerce.spark_transforms import deduplicate
        records = [("o1", "2026-12-01", "z", "r1", "old"),
                   ("o1", "2026-12-02", "a", "r2", "new-a"),
                   ("o1", "2026-12-02", "b", "r3", "new-b")]
        columns = ["order_id", "updated_at", "record_hash", "source_run_id", "value"]
        a = deduplicate(self.spark.createDataFrame(records, columns), ["order_id"]).collect()
        b = deduplicate(self.spark.createDataFrame(records[::-1], columns), ["order_id"]).collect()
        self.assertEqual(a, b)
        self.assertEqual(a[0].value, "new-b")

    def test_money_uses_decimal_arithmetic(self):
        from commerce.spark_transforms import line_amounts
        frame = self.spark.createDataFrame([(3, Decimal("0.10"))], "quantity long,unit_price decimal(20,4)")
        self.assertEqual(line_amounts(frame).first().line_total, Decimal("0.3000"))

    def test_item_validation_resolves_decimal_before_dropping_it(self):
        from commerce.spark_transforms import validate_item_values
        frame = self.spark.createDataFrame([
            ("o1", "valid", "p1", "3", "0.10"),
            ("o1", "fraction", "p1", "1.5", "0.10"),
            ("o1", "zero", "p1", "0", "0.10"),
            ("o1", "bad", "p1", "oops", "0.10"),
            ("o1", "negative_price", "p1", "1", "-1"),
        ], "order_id string,item_id string,product_id string,quantity string,unit_price string")
        result = validate_item_values(frame)
        rows = {row.item_id: row for row in result.collect()}
        self.assertFalse(rows["valid"].invalid)
        self.assertEqual(rows["valid"].quantity, 3)
        self.assertEqual(rows["valid"].unit_price, Decimal("0.1000"))
        self.assertTrue(all(rows[key].invalid for key in ("fraction", "zero", "bad", "negative_price")))
        self.assertNotIn("quantity_decimal", result.columns)

    def test_items_deduplicate_on_composite_key(self):
        from commerce.spark_transforms import deduplicate
        frame = self.spark.createDataFrame([("o1", "i1", "2026-12-01", "a", "r1"),
                                            ("o1", "i2", "2026-12-01", "a", "r1")],
                                           ["order_id", "item_id", "updated_at", "record_hash", "source_run_id"])
        self.assertEqual(deduplicate(frame, ["order_id", "item_id"]).count(), 2)
