"""Wheel entry point: End-to-end medallion pipeline (`pei-pipeline`)."""

from __future__ import annotations

from typing import Sequence

from pei_ecommerce.analytics.sql_reports import run_sql_analytics
from pei_ecommerce.io import get_spark_session
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config
from pei_ecommerce.logging_utils import get_logger
from pei_ecommerce.transforms.bronze import run_bronze_ingestion
from pei_ecommerce.transforms.gold import run_gold_aggregation
from pei_ecommerce.transforms.silver import (
    run_silver_customers,
    run_silver_orders,
    run_silver_products,
)

logger = get_logger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_base_parser("Run complete Bronze -> Silver -> Gold -> SQL Analytics pipeline.")
    _, config = parse_args_and_load_config(parser, argv)
    logger.info("Starting full E2E pipeline | env=%s | catalog=%s", config.environment, config.catalog)

    spark = get_spark_session(f"{config.project_name}_pipeline_{config.environment}")
    run_bronze_ingestion(spark, config)
    run_silver_customers(spark, config)
    run_silver_products(spark, config)
    run_silver_orders(spark, config)
    run_gold_aggregation(spark, config)
    run_sql_analytics(spark, config, persist_tables=True)
    logger.info("Completed full E2E pipeline successfully.")


if __name__ == "__main__":
    main()
