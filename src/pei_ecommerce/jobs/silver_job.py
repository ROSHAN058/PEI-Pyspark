"""Wheel entry point: Silver cleansing and enrichment (`pei-silver`)."""

from __future__ import annotations

from typing import Sequence

from pei_ecommerce.io import get_spark_session
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config
from pei_ecommerce.logging_utils import get_logger
from pei_ecommerce.transforms.silver import (
    run_silver_customers,
    run_silver_orders,
    run_silver_products,
)

logger = get_logger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_base_parser("Transform Bronze raw tables into Silver enriched tables.")
    parser.add_argument(
        "--dataset",
        default="all",
        choices=["all", "customers", "products", "orders"],
        help="Silver dataset to build. Use customers/products in parallel, then orders.",
    )
    args, config = parse_args_and_load_config(parser, argv)
    logger.info(
        "Starting Silver job | dataset=%s | env=%s | catalog=%s",
        args.dataset,
        config.environment,
        config.catalog,
    )

    spark = get_spark_session(f"{config.project_name}_silver_{args.dataset}_{config.environment}")
    if args.dataset in ("all", "customers"):
        run_silver_customers(spark, config)
    if args.dataset in ("all", "products"):
        run_silver_products(spark, config)
    if args.dataset in ("all", "orders"):
        run_silver_orders(spark, config)

    logger.info("Completed Silver job (dataset=%s) successfully.", args.dataset)


if __name__ == "__main__":
    main()
