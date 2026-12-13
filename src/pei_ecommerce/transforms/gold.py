"""Gold layer: Profit aggregation table by Year, Category, Sub-Category, and Customer (PySpark API)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pei_ecommerce.common.config import PipelineConfig
from pei_ecommerce.io import ensure_schemas, read_table, write_table
from pei_ecommerce.common.logging_utils import get_logger

logger = get_logger(__name__)


def build_agg_profit(df_enriched_orders: DataFrame, config: PipelineConfig) -> DataFrame:
    """Aggregate profit by Year, Product Category, Product Sub-Category, and Customer (pure PySpark)."""
    decimals = config.transformations.profit_decimal_places

    return (
        df_enriched_orders.groupBy(
            "order_year",
            "category",
            "sub_category",
            "customer_id",
            "customer_name",
        )
        .agg(
            F.round(F.sum("profit"), decimals).alias("total_profit"),
            F.round(F.avg("profit"), decimals).alias("avg_profit"),
            F.round(F.min("profit"), decimals).alias("min_profit"),
            F.round(F.max("profit"), decimals).alias("max_profit"),
            F.round(F.sum("price"), decimals).alias("total_revenue"),
            F.sum("quantity").alias("total_quantity"),
            F.count("row_id").alias("order_line_count"),
            F.countDistinct("order_id").alias("distinct_order_count"),
        )
        .orderBy("order_year", "category", "sub_category", "customer_id")
        .withColumn("_processed_at", F.current_timestamp())
    )


def run_gold_aggregation(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read Silver enriched_orders, compute Gold agg_profit, and persist."""
    ensure_schemas(spark, config)
    df_orders = read_table(spark, config.full_table_name("silver", "silver_orders"))
    df_agg = build_agg_profit(df_orders, config)

    cluster_cols = config.transformations.liquid_clustering.get("gold_agg_profit")
    target_table = config.full_table_name("gold", "gold_agg_profit")
    write_table(spark, df_agg, target_table, config, cluster_by=cluster_cols)
    logger.info("Persisted Gold aggregate table -> %s", target_table)
    return df_agg
