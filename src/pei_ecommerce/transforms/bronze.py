"""Bronze layer: raw source dataset ingestion into managed tables (PySpark DataFrame API)."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from pei_ecommerce.common.config import PipelineConfig, SourceDatasetConfig
from pei_ecommerce.common.exceptions import IngestionError
from pei_ecommerce.common.utils import ensure_schemas,rawDataReader,read_table, write_table
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import (
    RAW_CUSTOMERS_SOURCE_SCHEMA,
    RAW_ORDERS_SOURCE_SCHEMA,
    RAW_PRODUCTS_SOURCE_SCHEMA,
)

logger = get_logger(__name__)

_DATASET_SPECS: tuple[tuple[str, str, StructType], ...] = (
    ("orders", "bronze_orders", RAW_ORDERS_SOURCE_SCHEMA),
    ("customers", "bronze_customers", RAW_CUSTOMERS_SOURCE_SCHEMA),
    ("products", "bronze_products", RAW_PRODUCTS_SOURCE_SCHEMA),
)


def apply_column_mapping(df: DataFrame, source_cfg: SourceDatasetConfig, dataset_key: str) -> DataFrame:
    """Rename raw source columns to standardized snake_case names driven by JSON config."""
    mapping = source_cfg.column_mapping
    if not mapping:
        return df

    missing_cols = [src_col for src_col in mapping if src_col not in df.columns]
    if missing_cols:
        raise IngestionError(
            f"Source dataset '{dataset_key}' is missing expected columns: {missing_cols}. "
            f"Available columns: {df.columns}"
        )

    select_exprs = [F.col(f"`{src}`").alias(dst) for src, dst in mapping.items()]
    return df.select(*select_exprs)


def attach_bronze_metadata(df: DataFrame, source_path: str, env: str) -> DataFrame:
    """Attach standard ingestion audit metadata columns."""
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.lit(source_path))
        .withColumn("_env", F.lit(env))
    )


def ingest_raw_dataset(
    spark: SparkSession,
    config: PipelineConfig,
    dataset_key: str,
    table_key: str,
    schema: StructType,
) -> DataFrame:
    """Read a single raw source dataset, standardize column names, and persist Bronze table."""
    source_cfg: SourceDatasetConfig = getattr(config.sources, dataset_key)
    source_path = config.source_file_path(dataset_key)
    target_table = config.full_table_name("bronze", table_key)

    # Excel reader builds DataFrame directly with header names; JSON/CSV use explicit schema
    read_schema = None if source_cfg.format == "excel" else schema
    df_raw = rawDataReader(spark, source_cfg, source_path, schema=read_schema)
    df_mapped = apply_column_mapping(df_raw, source_cfg, dataset_key)
    df_bronze = attach_bronze_metadata(df_mapped, source_path, config.environment)

    write_table(spark, df_bronze, target_table, config)
    logger.info("Ingested Bronze dataset '%s' -> %s", dataset_key, target_table)
    return df_bronze


def run_bronze_ingestion(
    spark: SparkSession,
    config: PipelineConfig,
    datasets: list[str] | None = None,
) -> dict[str, DataFrame]:
    """Execute Bronze raw ingestion for all (or selected) source datasets."""
    ensure_schemas(spark, config)
    selected = set(datasets) if datasets else {spec[0] for spec in _DATASET_SPECS}
    results: dict[str, DataFrame] = {}

    for dataset_key, table_key, schema in _DATASET_SPECS:
        if dataset_key not in selected:
            continue
        results[dataset_key] = ingest_raw_dataset(spark, config, dataset_key, table_key, schema)

    return results
