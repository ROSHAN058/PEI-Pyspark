"""Unit tests for Gold profit aggregation and all 4 required SQL aggregate outputs."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession

from pei_ecommerce.analytics.sql_reports import run_sql_analytics
from pei_ecommerce.io import ensure_schemas, write_table
from pei_ecommerce.transforms.gold import build_agg_profit


def test_gold_agg_profit_and_sql_outputs(spark: SparkSession, make_local_config) -> None:
    config = make_local_config(env="dev")
    ensure_schemas(spark, config)

    enriched_orders = spark.createDataFrame(
        [
            (1, "O-1", 2016, "C-1", "Alice", "Furniture", "Chairs", 2, 100.0, 20.55),
            (2, "O-1", 2016, "C-1", "Alice", "Furniture", "Chairs", 1, 50.0, 10.45),
            (3, "O-2", 2016, "C-2", "Bob", "Technology", "Phones", 1, 300.0, -5.10),
            (4, "O-3", 2017, "C-1", "Alice", "Office Supplies", "Paper", 5, 40.0, 15.00),
        ],
        [
            "row_id",
            "order_id",
            "order_year",
            "customer_id",
            "customer_name",
            "category",
            "sub_category",
            "quantity",
            "price",
            "profit",
        ],
    )

    df_agg = build_agg_profit(enriched_orders, config)
    assert df_agg.count() == 3

    alice_2016 = df_agg.filter("customer_id = 'C-1' AND order_year = 2016").first()
    assert alice_2016["total_profit"] == pytest.approx(31.0)
    assert alice_2016["avg_profit"] == pytest.approx(15.5)
    assert alice_2016["min_profit"] == pytest.approx(10.45)
    assert alice_2016["max_profit"] == pytest.approx(20.55)
    assert alice_2016["order_line_count"] == 2
    assert alice_2016["distinct_order_count"] == 1
    assert alice_2016["total_quantity"] == 3

    write_table(spark, df_agg, config.full_table_name("gold", "gold_agg_profit"), config)

    sql_reports = run_sql_analytics(spark, config, persist_tables=True)
    assert set(sql_reports.keys()) == {
        "profit_by_year",
        "profit_by_year_category",
        "profit_by_customer",
        "profit_by_customer_year",
    }

    # 1. Profit by Year
    by_year = {r["order_year"]: r["total_profit"] for r in sql_reports["profit_by_year"].collect()}
    assert by_year[2016] == pytest.approx(25.90)
    assert by_year[2017] == pytest.approx(15.00)

    # 2. Profit by Year + Product Category
    by_year_cat = {
        (r["order_year"], r["category"]): r["total_profit"]
        for r in sql_reports["profit_by_year_category"].collect()
    }
    assert by_year_cat[(2016, "Furniture")] == pytest.approx(31.00)
    assert by_year_cat[(2016, "Technology")] == pytest.approx(-5.10)
    assert by_year_cat[(2017, "Office Supplies")] == pytest.approx(15.00)

    # 3. Profit by Customer
    by_cust = {
        r["customer_id"]: r["total_profit"] for r in sql_reports["profit_by_customer"].collect()
    }
    assert by_cust["C-1"] == pytest.approx(46.00)
    assert by_cust["C-2"] == pytest.approx(-5.10)

    # 4. Profit by Customer + Year
    by_cust_year = {
        (r["customer_id"], r["order_year"]): r["total_profit"]
        for r in sql_reports["profit_by_customer_year"].collect()
    }
    assert by_cust_year[("C-1", 2016)] == pytest.approx(31.00)
    assert by_cust_year[("C-1", 2017)] == pytest.approx(15.00)
    assert by_cust_year[("C-2", 2016)] == pytest.approx(-5.10)
