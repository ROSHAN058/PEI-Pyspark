"""Unit tests for the Silver layer (`pei_ecommerce.transforms.silver`)."""

from __future__ import annotations

import datetime
import unittest

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType, TimestampType

from pei_ecommerce.transforms.silver import (
    build_order_information,
    transform_customers,
    transform_orders,
    transform_products,
)
from tests.spark_test_base import SparkTestCase


class TestSilverTransforms(SparkTestCase):
    def test_transform_customers_cleans_fields_and_deduplicates(self) -> None:
        schema = StructType(
            [
                StructField("customer_id", StringType(), True),
                StructField("customer_name", StringType(), True),
                StructField("email", StringType(), True),
                StructField("phone", StringType(), True),
                StructField("address", StringType(), True),
                StructField("segment", StringType(), True),
                StructField("country", StringType(), True),
                StructField("city", StringType(), True),
                StructField("state", StringType(), True),
                StructField("postal_code", StringType(), True),
                StructField("region", StringType(), True),
                StructField("_ingested_at", TimestampType(), True),
            ]
        )
        t_old = datetime.datetime(2025, 1, 1, 10, 0, 0)
        t_new = datetime.datetime(2025, 1, 2, 10, 0, 0)

        rows = [
            # Old batch row (should be filtered out by latest_batch)
            ("C-OLD", "Old Batch", "old@example.com", "1234567890", "Old St", "Consumer", "United States", "NYC", "NY", "10001", "East", t_old),
            # Valid customer with dirty name, US country code + ext phone, short ZIP, newline address
            (" C-1 ", "J0hn  D0e!", "  JOHN@EXAMPLE.COM ", "001-212-555-1234 x99", "123 Main\nApt 4", " Consumer ", "United States", "New York", "NY", "1234.0", "East", t_new),
            # Duplicate customer_id in same batch with missing phone (should lose to C-1 above)
            ("C-1", "John Doe", "john@example.com", "#ERROR!", "123 Main", "Consumer", "United States", "New York", "NY", "1234", "East", t_new),
            # Customer with invalid phone token
            ("C-2", "Al!ce @mith", "", "-12345", "456 Oak", "Corporate", "Canada", "Toronto", "ON", "M5V", "North", t_new),
            # Blank customer_id (should be dropped)
            ("   ", "No ID", "noid@example.com", "2125550000", "Nowhere", "Consumer", "United States", "LA", "CA", "90001", "West", t_new),
        ]
        df_raw = self.spark.createDataFrame(rows, schema=schema)

        df_silver = transform_customers(df_raw)
        result = {r["customer_id"]: r for r in df_silver.collect()}

        self.assertEqual(set(result.keys()), {"C-1", "C-2"})

        c1 = result["C-1"]
        self.assertEqual(c1["customer_name"], "JohnDoei")
        self.assertEqual(c1["email"], "john@example.com")
        self.assertEqual(c1["phone"], "(212) 555-1234")
        self.assertTrue(c1["is_valid_phone"])
        self.assertEqual(c1["address"], "123 Main, Apt 4")
        self.assertEqual(c1["postal_code"], "01234")

        c2 = result["C-2"]
        self.assertEqual(c2["customer_name"], "Alice amith")
        self.assertIsNone(c2["email"])
        self.assertIsNone(c2["phone"])
        self.assertFalse(c2["is_valid_phone"])
        self.assertEqual(c2["postal_code"], "M5V")

    def test_transform_products_cleans_whitespace_and_deduplicates(self) -> None:
        rows = [
            (" P-1 ", "Furniture ", " Chairs", "Ergo\u00a0  Chair", "CA", "120.50"),
            ("P-1", "Furniture", "Chairs", "Ergo Chair", "CA", "150.00"),
            ("", "Office Supplies", "Paper", "Blank ID", "NY", "5.00"),
        ]
        df_raw = self.spark.createDataFrame(
            rows,
            ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"],
        )

        df_silver = transform_products(df_raw)
        result = df_silver.collect()

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["product_id"], "P-1")
        self.assertEqual(result[0]["product_name"], "Ergo Chair")
        self.assertEqual(result[0]["price_per_product"], 150.0)

    def test_transform_orders_parses_multi_format_dates_and_rounds_profit(self) -> None:
        rows = [
            (1, "O-1", "15/06/2023", "18/06/2023", "Standard Class", "C-1", "P-1", 2, 100.456, 0.1, 25.678),
            (2, "O-2", "2024-03-05", "2024-03-08", "First Class", "C-2", "P-1", 1, 50.123, 0.0, -4.556),
            # Duplicate row_id=1 with older date (should be deduplicated)
            (1, "O-1", "01/01/2022", "03/01/2022", "Standard Class", "C-1", "P-1", 2, 99.0, 0.0, 10.0),
        ]
        df_raw = self.spark.createDataFrame(
            rows,
            [
                "row_id",
                "order_id",
                "order_date",
                "ship_date",
                "ship_mode",
                "customer_id",
                "product_id",
                "quantity",
                "price",
                "discount",
                "profit",
            ],
        )

        df_silver = transform_orders(df_raw, date_format="d/M/yyyy", profit_decimals=2)
        result = {r["row_id"]: r for r in df_silver.collect()}

        self.assertEqual(set(result.keys()), {1, 2})
        self.assertEqual(result[1]["order_date"], datetime.date(2023, 6, 15))
        self.assertEqual(result[1]["order_year"], 2023)
        self.assertEqual(result[1]["price"], 100.46)
        self.assertEqual(result[1]["profit"], 25.68)

        self.assertEqual(result[2]["order_date"], datetime.date(2024, 3, 5))
        self.assertEqual(result[2]["order_year"], 2024)
        self.assertEqual(result[2]["profit"], -4.56)

    def test_build_order_information_enriches_and_falls_back_to_unknown(self) -> None:
        df_orders = self.spark.createDataFrame(
            [
                (1, "O-1", datetime.date(2023, 6, 15), 2023, datetime.date(2023, 6, 18), "Standard", "C-1", "P-1", 3, 100.555, 0.1, 18.234),
                (2, "O-2", datetime.date(2024, 1, 10), 2024, datetime.date(2024, 1, 12), "Same Day", "C-MISSING", "P-MISSING", 1, 20.0, 0.0, 5.129),
            ],
            [
                "row_id",
                "order_id",
                "order_date",
                "order_year",
                "ship_date",
                "ship_mode",
                "customer_id",
                "product_id",
                "quantity",
                "price",
                "discount",
                "profit",
            ],
        )
        df_customers = self.spark.createDataFrame(
            [("C-1", "Jane Doe", "United States")],
            ["customer_id", "customer_name", "country"],
        )
        df_products = self.spark.createDataFrame(
            [("P-1", "Technology", "Phones")],
            ["product_id", "category", "sub_category"],
        )

        df_info = build_order_information(df_orders, df_customers, df_products, profit_decimals=2)
        result = {r["row_id"]: r for r in df_info.collect()}

        self.assertEqual(result[1]["customer_name"], "Jane Doe")
        self.assertEqual(result[1]["country"], "United States")
        self.assertEqual(result[1]["category"], "Technology")
        self.assertEqual(result[1]["sub_category"], "Phones")
        self.assertEqual(result[1]["profit"], 18.23)
        self.assertEqual(result[1]["price"], 100.56)

        self.assertEqual(result[2]["customer_name"], "Unknown")
        self.assertEqual(result[2]["country"], "Unknown")
        self.assertEqual(result[2]["category"], "Unknown")
        self.assertEqual(result[2]["sub_category"], "Unknown")
        self.assertEqual(result[2]["profit"], 5.13)


if __name__ == "__main__":
    unittest.main()
