"""SQL-based profit analytics executing `sql/profit_analytics.sql` over Gold `agg_profit`.

Produces and persists the 4 required SQL aggregate reports:
  1. Profit by Year               -> <catalog>.<gold>.rpt_profit_by_year
  2. Profit by Year + Category    -> <catalog>.<gold>.rpt_profit_by_year_category
  3. Profit by Customer           -> <catalog>.<gold>.rpt_profit_by_customer
  4. Profit by Customer + Year    -> <catalog>.<gold>.rpt_profit_by_customer_year
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from pei_ecommerce.common.exceptions import ConfigError
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.quality import run_checks
from pei_ecommerce.common.spark_utlis import read_table, write_table

logger = get_logger(__name__)

REPORT_LIST = [
    "profit_by_year",
    "profit_by_year_category",
    "profit_by_customer",
    "profit_by_customer_year",
]


def run_sql_analytics(
    spark: SparkSession,
    catalog: str,
    gold_schema: str,
    queries: Mapping[str, Mapping[str, Any]],
    agg_table: str | None = None,
    report_list: list[str] = REPORT_LIST,
    profit_decimals: int = 2,
    write_mode: str = "overwrite",
    persist_tables: bool = True,
    min_rows: int = 1,
) -> dict[str, DataFrame]:
    """Parse `sql_queries`, execute each SQL report, persist Gold tables, and run DQ checks."""

    if not agg_table:
        agg_table = "agg_profit"

    if "." not in agg_table:
        agg_table = f"{catalog}.{gold_schema}.{agg_table}"

    outputs: dict[str, DataFrame] = {}
    for report_key in report_list:
        if report_key not in queries:
            logger.warning("Query for report '%s' not found.", report_key)
            continue

        query_cfg = queries[report_key]
        target_table_name = query_cfg.get("target_table")
        raw_sql = query_cfg.get("query")
        if not target_table_name or not raw_sql:
            raise ConfigError(
                f"SQL query config for '{report_key}' must define both 'target_table' and 'query'."
            )

        sql_stmt = raw_sql.format(
            agg_table=agg_table,
            profit_decimals=profit_decimals,
        )
        logger.info("Executing SQL profit analytics report: %s", report_key)
        df_report = spark.sql(sql_stmt)

        if persist_tables:
            target_table = f"{catalog}.{gold_schema}.{target_table_name}"
            write_table(df_report, target_table, mode=write_mode)

            df_written = read_table(spark, target_table)
            run_checks(df_written, dataset=target_table, min_rows=min_rows)
            logger.info("Persisted SQL report '%s' -> %s", report_key, target_table)
            outputs[report_key] = df_written
        else:
            outputs[report_key] = df_report

    return outputs
