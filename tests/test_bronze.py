"""Unit tests for the Bronze layer (`pei_ecommerce.transforms.bronze`)."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pei_ecommerce.common.spark_utlis import apply_column_mapping, attach_metadata
from pei_ecommerce.transforms.bronze import ingest_raw_dataset
from tests.spark_test_base import SparkTestCase


class TestBronzeTransforms(SparkTestCase):
    def test_apply_column_mapping_renames_columns(self) -> None:
        df = self.spark.createDataFrame(
            [("P1", "Furniture", 12.5)],
            ["Product ID", "Category", "Price per product"],
        )
        mapping = {
            "Product ID": "product_id",
            "Category": "category",
            "Price per product": "price_per_product",
        }

        result = apply_column_mapping(df, mapping)

        self.assertEqual(result.columns, ["product_id", "category", "price_per_product"])
        row = result.collect()[0]
        self.assertEqual(row["product_id"], "P1")
        self.assertEqual(row["category"], "Furniture")
        self.assertEqual(row["price_per_product"], 12.5)

    def test_attach_metadata_adds_audit_columns(self) -> None:
        df = self.spark.createDataFrame([("O1",)], ["order_id"])

        result = attach_metadata(df, source_path="/landing/Orders.json", env="dev")

        self.assertIn("_source_file", result.columns)
        self.assertIn("_env", result.columns)
        self.assertIn("_ingested_at", result.columns)
        row = result.collect()[0]
        self.assertEqual(row["_source_file"], "/landing/Orders.json")
        self.assertEqual(row["_env"], "dev")
        self.assertIsNotNone(row["_ingested_at"])

    def test_ingest_raw_dataset_reads_json_maps_columns_and_writes(self) -> None:
        sample_orders = [
            {
                "Row ID": 1,
                "Order ID": "CA-2023-1001",
                "Order Date": "15/06/2023",
                "Customer ID": "C-1",
                "Product ID": "P-1",
                "Quantity": 2,
                "Price": 50.0,
                "Discount": 0.1,
                "Profit": 12.345,
            }
        ]
        source_cfg = {
            "file_name": "Orders.json",
            "format": "json",
            "options": {"multiline": "true"},
            "column_mapping": {
                "Row ID": "row_id",
                "Order ID": "order_id",
                "Order Date": "order_date",
                "Customer ID": "customer_id",
                "Product ID": "product_id",
                "Quantity": "quantity",
                "Price": "price",
                "Discount": "discount",
                "Profit": "profit",
            },
        }

        with tempfile.TemporaryDirectory() as tmpdir:
            json_path = Path(tmpdir) / "Orders.json"
            json_path.write_text(json.dumps(sample_orders), encoding="utf-8")

            with (
                patch("pei_ecommerce.transforms.bronze.write_table") as mock_write,
                patch("pei_ecommerce.transforms.bronze.count_rows", return_value=1) as mock_count,
            ):
                df_bronze = ingest_raw_dataset(
                    spark=self.spark,
                    dataset_key="orders",
                    source_cfg=source_cfg,
                    source_base_path=tmpdir,
                    target_table="pei_dev.bronze.raw_orders",
                    env="dev",
                    write_mode="append",
                    enable_cdf=True,
                )

                mock_write.assert_called_once()
                _, kwargs = mock_write.call_args
                self.assertEqual(kwargs["mode"], "append")
                self.assertTrue(kwargs["enable_cdf"])
                mock_count.assert_called_once_with(self.spark, "pei_dev.bronze.raw_orders")

                rows = df_bronze.collect()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["order_id"], "CA-2023-1001")
                self.assertEqual(rows[0]["_env"], "dev")
                self.assertTrue(rows[0]["_source_file"].endswith("Orders.json"))


if __name__ == "__main__":
    unittest.main()
