"""Shared CLI argument parsing and config resolution for wheel entry points."""

from __future__ import annotations

import argparse
from typing import Any, Sequence

from pei_ecommerce.config import SUPPORTED_ENVIRONMENTS, PipelineConfig, load_config


def build_base_parser(description: str) -> argparse.ArgumentParser:
    """Create an ArgumentParser with standard environment and JSON config flags."""
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument(
        "--env",
        default="dev",
        choices=sorted(SUPPORTED_ENVIRONMENTS),
        help="Target deployment environment (dev, qa, prod). Default: dev.",
    )
    parser.add_argument(
        "--config-path",
        default=None,
        help="Optional explicit path to an environment JSON config file.",
    )
    parser.add_argument(
        "--base-config-path",
        default=None,
        help="Optional explicit path to base.json config file.",
    )
    parser.add_argument(
        "--catalog",
        default=None,
        help="Optional runtime override for Unity Catalog name.",
    )
    parser.add_argument(
        "--source-base-path",
        default=None,
        help="Optional runtime override for raw source directory / UC Volume path.",
    )
    parser.add_argument(
        "--table-format",
        default=None,
        choices=["delta", "parquet"],
        help="Optional runtime override for output table format.",
    )
    parser.add_argument(
        "--no-catalog-namespace",
        action="store_true",
        help="Use 2-part schema.table names instead of 3-part catalog.schema.table (for local runs).",
    )
    return parser


def resolve_config_from_args(args: argparse.Namespace) -> PipelineConfig:
    """Resolve PipelineConfig from parsed CLI arguments."""
    overrides: dict[str, Any] = {}
    if args.catalog:
        overrides["catalog"] = args.catalog
    if args.source_base_path:
        overrides.setdefault("storage", {})["source_base_path"] = args.source_base_path
    if args.table_format:
        overrides.setdefault("transformations", {})["table_format"] = args.table_format
    if args.no_catalog_namespace:
        overrides.setdefault("transformations", {})["use_catalog_namespace"] = False

    return load_config(
        env=args.env,
        config_path=args.config_path,
        base_config_path=args.base_config_path,
        overrides=overrides or None,
    )


def parse_args_and_load_config(
    parser: argparse.ArgumentParser,
    argv: Sequence[str] | None = None,
) -> tuple[argparse.Namespace, PipelineConfig]:
    args = parser.parse_args(argv)
    config = resolve_config_from_args(args)
    return args, config
