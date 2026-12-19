"""Gold layer: Profit aggregation table by Year, Category, Sub-Category, and Customer (pure PySpark)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.quality import Check, run_checks
from pei_ecommerce.common.spark_utlis import read_table, write_table

logger = get_logger(__name__)


def build_agg_profit(
    df_order_info: DataFrame,
    *,
    profit_decimals: int = 2,
    gold_agg_profit: list[str] | None = None,
) -> DataFrame:
    """One row per (year, category, sub-category, customer) with profit totals.

    Plain English: group all order lines together and add up their profit,
    revenue and quantity in a single pass.
    """
    return (
        df_order_info.groupBy(*gold_agg_profit)
        .agg(
            F.round(F.sum("profit"), profit_decimals).alias("total_profit"),
            F.round(F.avg("profit"), profit_decimals).alias("avg_profit"),
            F.round(F.min("profit"), profit_decimals).alias("min_profit"),
            F.round(F.max("profit"), profit_decimals).alias("max_profit"),
            F.round(F.sum("price"), profit_decimals).alias("total_revenue"),
            F.sum("quantity").alias("total_quantity"),
            F.count("row_id").alias("order_line_count"),
            F.countDistinct("order_id").alias("distinct_order_count"),
        )
        .withColumn("_processed_at", F.current_timestamp())
    )


def run_gold_aggregation(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    write_mode: str = "overwrite",
    profit_decimals: int = 2,
    gold_agg_profit: list[str] | None = None,
    min_rows: int = 1,
) -> DataFrame:
    """Read Silver order_information, compute Gold agg_profit, persist Delta, and run DQ gates."""
    logger.info("Running Gold aggregation: %s -> %s", source_table, target_table)
    df_order_info = read_table(spark, source_table)
    df_agg = build_agg_profit(df_order_info, profit_decimals=profit_decimals,gold_agg_profit=gold_agg_profit)

    # Save the aggregate, then run the data-quality checks on the saved table.
    write_table(df_agg, target_table, mode=write_mode)

    df_written = read_table(spark, target_table)
    run_checks(
        df_written,
        dataset=target_table,
        unique_key=gold_agg_profit,
        min_rows=min_rows,
        checks=[
            Check("null_order_year", F.col("order_year").isNull(), fail=True),
            Check("null_total_profit", F.col("total_profit").isNull(), fail=True),
        ],
    )
    logger.info("Persisted Gold aggregate table -> %s", target_table)
    return df_written
