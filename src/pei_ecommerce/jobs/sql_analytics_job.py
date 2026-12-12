"""Wheel entry point: SQL analytics reporting outputs (`pei-sql-analytics`)."""

from __future__ import annotations

from typing import Sequence

from pei_ecommerce.analytics.sql_reports import run_sql_analytics
from pei_ecommerce.io import get_spark_session
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config
from pei_ecommerce.logging_utils import get_logger

logger = get_logger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    parser = build_base_parser("Run SQL aggregate queries over Gold agg_profit table.")
    parser.add_argument(
        "--skip-persist",
        action="store_true",
        help="Execute SQL queries without persisting Gold reporting tables.",
    )
    parser.add_argument(
        "--preview-rows",
        type=int,
        default=10,
        help="Number of preview rows to print per SQL report (0 to disable). Default: 10.",
    )
    args, config = parse_args_and_load_config(parser, argv)
    logger.info("Starting SQL analytics job | env=%s | catalog=%s", config.environment, config.catalog)

    spark = get_spark_session(f"{config.project_name}_sql_analytics_{config.environment}")
    reports = run_sql_analytics(spark, config, persist_tables=not args.skip_persist)

    if args.preview_rows > 0:
        for report_name, df in reports.items():
            logger.info("--- SQL Output Preview: %s ---", report_name)
            df.show(args.preview_rows, truncate=False)

    logger.info("Completed SQL analytics job successfully.")


if __name__ == "__main__":
    main()
