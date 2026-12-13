"""SQL-based profit aggregates over the Gold agg_profit table.

Task requirement:
  Using SQL output the following aggregates:
    1. Profit by Year
    2. Profit by Year + Product Category
    3. Profit by Customer
    4. Profit by Customer + Year
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession

from pei_ecommerce.config import PipelineConfig
from pei_ecommerce.io import ensure_schemas, write_table
from pei_ecommerce.common.logging_utlis import get_logger

logger = get_logger(__name__)


def get_sql_queries(config: PipelineConfig) -> dict[str, tuple[str, str]]:
    """Return mapping of report_key -> (target_table_key, SQL query string)."""
    agg_table = config.full_table_name("gold", "gold_agg_profit")
    decimals = config.transformations.profit_decimal_places

    return {
        "profit_by_year": (
            "gold_profit_by_year",
            f"""
            SELECT
                order_year,
                ROUND(SUM(total_profit), {decimals}) AS total_profit,
                SUM(order_line_count) AS order_line_count,
                SUM(total_quantity) AS total_quantity
            FROM {agg_table}
            GROUP BY order_year
            ORDER BY order_year
            """.strip(),
        ),
        "profit_by_year_category": (
            "gold_profit_by_year_category",
            f"""
            SELECT
                order_year,
                category,
                ROUND(SUM(total_profit), {decimals}) AS total_profit,
                SUM(order_line_count) AS order_line_count,
                SUM(total_quantity) AS total_quantity
            FROM {agg_table}
            GROUP BY order_year, category
            ORDER BY order_year, category
            """.strip(),
        ),
        "profit_by_customer": (
            "gold_profit_by_customer",
            f"""
            SELECT
                customer_id,
                customer_name,
                ROUND(SUM(total_profit), {decimals}) AS total_profit,
                SUM(order_line_count) AS order_line_count,
                SUM(total_quantity) AS total_quantity
            FROM {agg_table}
            GROUP BY customer_id, customer_name
            ORDER BY total_profit DESC, customer_id
            """.strip(),
        ),
        "profit_by_customer_year": (
            "gold_profit_by_customer_year",
            f"""
            SELECT
                customer_id,
                customer_name,
                order_year,
                ROUND(SUM(total_profit), {decimals}) AS total_profit,
                SUM(order_line_count) AS order_line_count,
                SUM(total_quantity) AS total_quantity
            FROM {agg_table}
            GROUP BY customer_id, customer_name, order_year
            ORDER BY customer_id, order_year
            """.strip(),
        ),
    }


def run_sql_analytics(
    spark: SparkSession,
    config: PipelineConfig,
    persist_tables: bool = True,
) -> dict[str, DataFrame]:
    """Execute all 4 SQL aggregate queries and optionally persist them as Gold reporting tables."""
    ensure_schemas(spark, config)
    queries = get_sql_queries(config)
    outputs: dict[str, DataFrame] = {}

    for report_key, (table_key, sql_stmt) in queries.items():
        logger.info("Executing SQL aggregate report: %s", report_key)
        df_report = spark.sql(sql_stmt)
        if persist_tables:
            target_table = config.full_table_name("gold", table_key)
            write_table(spark, df_report, target_table, config)
            logger.info("Persisted SQL report '%s' -> %s", report_key, target_table)
        outputs[report_key] = df_report

    return outputs
