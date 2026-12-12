"""Wheel entry point: Bronze raw table ingestion (`pei-bronze`)."""

from __future__ import annotations

from typing import Sequence

from pei_ecommerce.io import get_spark_session
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config
from pei_ecommerce.logging_utils import get_logger
from pei_ecommerce.transforms.bronze import run_bronze_ingestion

logger = get_logger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_base_parser("Ingest raw e-commerce source files into Bronze tables.")
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=["orders", "customers", "products"],
        default=None,
        help="Optional subset of datasets to ingest. Defaults to all three.",
    )
    args, config = parse_args_and_load_config(parser, argv)
    logger.info("Starting Bronze ingestion job | env=%s | catalog=%s", config.environment, config.catalog)

    spark = get_spark_session(f"{config.project_name}_bronze_{config.environment}")
    run_bronze_ingestion(spark, config, datasets=args.datasets)
    logger.info("Completed Bronze ingestion job successfully.")


if __name__ == "__main__":
    main()
