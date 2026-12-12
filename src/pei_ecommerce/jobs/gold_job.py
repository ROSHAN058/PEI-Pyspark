"""Wheel entry point: Gold profit aggregation (`pei-gold`)."""

from __future__ import annotations

from typing import Sequence

from pei_ecommerce.io import get_spark_session
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config
from pei_ecommerce.logging_utils import get_logger
from pei_ecommerce.transforms.gold import run_gold_aggregation

logger = get_logger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_base_parser("Build Gold agg_profit table from Silver enriched_orders.")
    _, config = parse_args_and_load_config(parser, argv)
    logger.info("Starting Gold aggregation job | env=%s | catalog=%s", config.environment, config.catalog)

    spark = get_spark_session(f"{config.project_name}_gold_{config.environment}")
    run_gold_aggregation(spark, config)
    logger.info("Completed Gold aggregation job successfully.")


if __name__ == "__main__":
    main()
