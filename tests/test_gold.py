"""Unit tests for the Gold layer (`pei_ecommerce.transforms.gold`)."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from pei_ecommerce.common.exceptions import DataQualityError
from pei_ecommerce.common.utils import load_config
from pei_ecommerce.transforms.gold import (
    build_agg_profit,
    run_gold_aggregation,
)
from tests.spark_test_base import SparkTestCase

GOLD_GROUP_COLS = load_config()["transformations"]["gold_agg_profit"]


class TestGoldTransforms(SparkTestCase):
    def _sample_order_info(self):
        return self.spark.createDataFrame(
            [
                # Same group: (2023, Technology, Phones, C-1, Jane Doe) -> 2 lines, 2 distinct orders
                (1, "O-1", 2023, "Technology", "Phones", "C-1", "Jane Doe", 2, 100.0, 20.123),
                (2, "O-2", 2023, "Technology", "Phones", "C-1", "Jane Doe", 3, 150.0, 30.456),
                # Different group: (2024, Furniture, Chairs, C-2, John Smith)
                (3, "O-3", 2024, "Furniture", "Chairs", "C-2", "John Smith", 1, 200.0, -5.50),
            ],
            [
                "row_id",
                "order_id",
                "order_year",
                "category",
                "sub_category",
                "customer_id",
                "customer_name",
                "quantity",
                "price",
                "profit",
            ],
        )

    def test_build_agg_profit_computes_expected_metrics(self) -> None:
        df_agg = build_agg_profit(
            self._sample_order_info(),
            profit_decimals=2,
            gold_agg_profit=GOLD_GROUP_COLS,
        )
        rows = {(r["order_year"], r["customer_id"]): r for r in df_agg.collect()}

        self.assertEqual(len(rows), 2)

        r1 = rows[(2023, "C-1")]
        self.assertEqual(r1["customer_name"], "Jane Doe")
        self.assertEqual(r1["category"], "Technology")
        self.assertEqual(r1["sub_category"], "Phones")
        self.assertEqual(r1["total_profit"], 50.58)
        self.assertEqual(r1["avg_profit"], 25.29)
        self.assertEqual(r1["min_profit"], 20.12)
        self.assertEqual(r1["max_profit"], 30.46)
        self.assertEqual(r1["total_revenue"], 250.0)
        self.assertEqual(r1["total_quantity"], 5)
        self.assertEqual(r1["order_line_count"], 2)
        self.assertEqual(r1["distinct_order_count"], 2)
        self.assertIsNotNone(r1["_processed_at"])

        r2 = rows[(2024, "C-2")]
        self.assertEqual(r2["total_profit"], -5.5)
        self.assertEqual(r2["order_line_count"], 1)

    def test_config_gold_group_cols_includes_customer_name(self) -> None:
        self.assertIn("customer_name", GOLD_GROUP_COLS)
        df_agg = build_agg_profit(self._sample_order_info(), gold_agg_profit=GOLD_GROUP_COLS)
        for col_name in GOLD_GROUP_COLS:
            self.assertIn(col_name, df_agg.columns)

    def test_run_gold_aggregation_persists_and_passes_dq(self) -> None:
        df_info = self._sample_order_info()
        captured = {}

        def fake_write(df, table_name, mode="overwrite"):
            captured["df"] = df
            captured["table"] = table_name
            captured["mode"] = mode

        with (
            patch(
                "pei_ecommerce.transforms.gold.read_table",
                side_effect=lambda _spark, tbl: df_info if "order_information" in tbl else captured["df"],
            ),
            patch("pei_ecommerce.transforms.gold.write_table", side_effect=fake_write),
        ):
            df_out = run_gold_aggregation(
                spark=self.spark,
                source_table="pei_dev.silver.order_information",
                target_table="pei_dev.gold.agg_profit",
                write_mode="overwrite",
                profit_decimals=2,
                gold_agg_profit=GOLD_GROUP_COLS,
                min_rows=1,
            )

        self.assertEqual(captured["table"], "pei_dev.gold.agg_profit")
        self.assertEqual(captured["mode"], "overwrite")
        self.assertEqual(df_out.count(), 2)

    def test_run_gold_aggregation_fails_dq_on_null_order_year(self) -> None:
        from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

        schema = StructType(
            [
                StructField("row_id", IntegerType(), True),
                StructField("order_id", StringType(), True),
                StructField("order_year", IntegerType(), True),
                StructField("category", StringType(), True),
                StructField("sub_category", StringType(), True),
                StructField("customer_id", StringType(), True),
                StructField("customer_name", StringType(), True),
                StructField("quantity", IntegerType(), True),
                StructField("price", DoubleType(), True),
                StructField("profit", DoubleType(), True),
            ]
        )
        df_bad = self.spark.createDataFrame(
            [(1, "O-1", None, "Tech", "Phones", "C-1", "Jane", 1, 10.0, 2.0)],
            schema=schema,
        )
        captured = {}

        with (
            patch(
                "pei_ecommerce.transforms.gold.read_table",
                side_effect=lambda _spark, tbl: df_bad if "order_information" in tbl else captured["df"],
            ),
            patch(
                "pei_ecommerce.transforms.gold.write_table",
                side_effect=lambda df, tbl, mode="overwrite": captured.setdefault("df", df),
            ),
        ):
            with self.assertRaises(DataQualityError):
                run_gold_aggregation(
                    spark=self.spark,
                    source_table="pei_dev.silver.order_information",
                    target_table="pei_dev.gold.agg_profit",
                    gold_agg_profit=GOLD_GROUP_COLS,
                )


if __name__ == "__main__":
    unittest.main()
