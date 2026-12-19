"""Unit tests for the SQL Profit Analytics layer (`pei_ecommerce.transforms.sql_reports`)."""

from __future__ import annotations

import unittest

from pei_ecommerce.common.exceptions import ConfigError
from pei_ecommerce.common.utils import load_config
from pei_ecommerce.transforms.sql_reports import REPORT_LIST, run_sql_analytics
from tests.spark_test_base import SparkTestCase


class TestSqlAnalytics(SparkTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.df_agg = self.spark.createDataFrame(
            [
                (2023, "Technology", "Phones", "C-1", "Alice", 100.126, 2, 5),
                (2023, "Furniture", "Chairs", "C-1", "Alice", 50.004, 1, 2),
                (2023, "Technology", "Phones", "C-2", "Bob", 200.500, 3, 6),
                (2024, "Furniture", "Tables", "C-1", "Alice", 75.255, 2, 4),
            ],
            [
                "order_year",
                "category",
                "sub_category",
                "customer_id",
                "customer_name",
                "total_profit",
                "order_line_count",
                "total_quantity",
            ],
        )
        # Register as a global temp view so Spark SQL can query it via `global_temp.<view>`
        self.view_name = "global_temp.test_agg_profit_view"
        self.df_agg.createOrReplaceGlobalTempView("test_agg_profit_view")
        self.queries = load_config()["sql_queries"]

    def test_run_sql_analytics_executes_all_four_reports_accurately(self) -> None:
        # Use a qualified temp view name (`default.test_agg_profit_view`) so catalog.schema isn't prepended
        outputs = run_sql_analytics(
            spark=self.spark,
            catalog="pei_dev",
            gold_schema="gold",
            queries=self.queries,
            agg_table=self.view_name,
            profit_decimals=2,
            persist_tables=False,
        )

        self.assertEqual(set(outputs.keys()), set(REPORT_LIST))

        # 1. Profit by Year
        by_year = {r["order_year"]: r for r in outputs["profit_by_year"].collect()}
        self.assertEqual(by_year[2023]["total_profit"], 350.63)
        self.assertEqual(by_year[2023]["order_line_count"], 6)
        self.assertEqual(by_year[2023]["total_quantity"], 13)
        self.assertEqual(by_year[2024]["total_profit"], 75.26)

        # 2. Profit by Year + Category
        by_year_cat = {
            (r["order_year"], r["category"]): r
            for r in outputs["profit_by_year_category"].collect()
        }
        self.assertEqual(by_year_cat[(2023, "Technology")]["total_profit"], 300.63)
        self.assertEqual(by_year_cat[(2023, "Furniture")]["total_profit"], 50.0)
        self.assertEqual(by_year_cat[(2024, "Furniture")]["total_profit"], 75.26)

        # 3. Profit by Customer (ordered by total_profit DESC)
        by_cust = outputs["profit_by_customer"].collect()
        self.assertEqual(by_cust[0]["customer_id"], "C-1")
        self.assertEqual(by_cust[0]["customer_name"], "Alice")
        self.assertEqual(by_cust[0]["total_profit"], 225.39)
        self.assertEqual(by_cust[1]["customer_id"], "C-2")
        self.assertEqual(by_cust[1]["total_profit"], 200.5)

        # 4. Profit by Customer + Year
        by_cust_year = {
            (r["customer_id"], r["order_year"]): r
            for r in outputs["profit_by_customer_year"].collect()
        }
        self.assertEqual(by_cust_year[("C-1", 2023)]["total_profit"], 150.13)
        self.assertEqual(by_cust_year[("C-1", 2024)]["total_profit"], 75.26)
        self.assertEqual(by_cust_year[("C-2", 2023)]["total_profit"], 200.5)

    def test_run_sql_analytics_respects_profit_decimals_param(self) -> None:
        outputs = run_sql_analytics(
            spark=self.spark,
            catalog="pei_dev",
            gold_schema="gold",
            queries=self.queries,
            agg_table=self.view_name,
            report_list=["profit_by_year"],
            profit_decimals=1,
            persist_tables=False,
        )
        by_year = {r["order_year"]: r for r in outputs["profit_by_year"].collect()}
        self.assertEqual(by_year[2023]["total_profit"], 350.6)
        self.assertEqual(by_year[2024]["total_profit"], 75.3)

    def test_run_sql_analytics_raises_config_error_on_invalid_query_entry(self) -> None:
        bad_queries = {"profit_by_year": {"target_table": "gold_profit_by_year"}}
        with self.assertRaises(ConfigError):
            run_sql_analytics(
                spark=self.spark,
                catalog="pei_dev",
                gold_schema="gold",
                queries=bad_queries,
                agg_table=self.view_name,
                report_list=["profit_by_year"],
                persist_tables=False,
            )


if __name__ == "__main__":
    unittest.main()
