"""End-to-end integration test executing the full medallion pipeline on the real source datasets."""

from __future__ import annotations

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from pei_ecommerce.analytics.sql_reports import run_sql_analytics
from pei_ecommerce.transforms.bronze import run_bronze_ingestion
from pei_ecommerce.transforms.gold import run_gold_aggregation
from pei_ecommerce.transforms.silver import (
    run_silver_customers,
    run_silver_orders,
    run_silver_products,
)


def test_full_medallion_pipeline_on_real_datasets(
    spark: SparkSession, make_local_config
) -> None:
    config = make_local_config(env="prod", fail_on_error=True)

    # Task 1: Bronze raw tables
    bronze = run_bronze_ingestion(spark, config)
    assert bronze["orders"].count() == 9994
    assert bronze["customers"].count() == 793
    assert bronze["products"].count() == 1851

    # Task 2: Silver enriched dimensions
    silver_customers = run_silver_customers(spark, config)
    silver_products = run_silver_products(spark, config)

    assert silver_customers.count() == 793
    # 33 duplicate Product IDs in Products.csv must be deterministically deduplicated
    assert silver_products.count() == 1818
    assert silver_products.select("product_id").distinct().count() == 1818

    # Verify customer cleaning quality on real data
    assert silver_customers.filter(F.col("phone") == "#ERROR!").count() == 0
    assert (
        silver_customers.filter(
            (F.col("country") == "United States") & (F.length(F.col("postal_code")) < 5)
        ).count()
        == 0
    )
    preserved_unicode = {
        r["customer_name"]
        for r in silver_customers.filter(
            F.col("customer_name").isin(["Peter Bühler", "Neil Französisch"])
        ).collect()
    }
    assert preserved_unicode == {"Peter Bühler", "Neil Französisch"}

    # Task 3: Silver master enriched orders (no fan-out, no lost orders!)
    silver_orders = run_silver_orders(spark, config)
    assert silver_orders.count() == 9994
    assert silver_orders.filter(F.col("order_date").isNull()).count() == 0
    # Verify profit is rounded to 2 decimal places
    assert (
        silver_orders.filter(F.abs(F.col("profit") - F.round(F.col("profit"), 2)) > 1e-9).count()
        == 0
    )
    # 44 distinct products missing in Products.csv are preserved cleanly via LEFT JOIN
    assert silver_orders.filter(~F.col("has_product_match")).count() > 0

    # Task 4: Gold agg_profit
    gold_agg = run_gold_aggregation(spark, config)
    assert gold_agg.count() > 0

    # Task 5: SQL Analytics outputs
    sql_reports = run_sql_analytics(spark, config, persist_tables=True)

    # Financial reconciliation across Silver -> Gold -> all 4 SQL reports
    silver_total_profit = round(
        silver_orders.agg(F.sum("profit")).first()[0], 2
    )
    gold_total_profit = round(
        gold_agg.agg(F.sum("total_profit")).first()[0], 2
    )
    assert gold_total_profit == pytest.approx(silver_total_profit, abs=0.05)

    for report_name, df_report in sql_reports.items():
        report_total = round(df_report.agg(F.sum("total_profit")).first()[0], 2)
        assert report_total == pytest.approx(
            gold_total_profit, abs=0.05
        ), f"Profit reconciliation mismatch in SQL report '{report_name}'"
