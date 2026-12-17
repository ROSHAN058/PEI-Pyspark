"""Bronze layer: config-driven raw source dataset ingestion into managed tables."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pei_ecommerce.common.exceptions import IngestionError
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import count_rows, rawDataReader, write_table

logger = get_logger(__name__)


def apply_column_mapping(
    df: DataFrame,
    column_mapping: dict[str, str],
    dataset_key: str,
) -> DataFrame:
    """Rename raw source columns to standardized snake_case names driven by JSON config."""
    if not column_mapping:
        return df

    select_exprs = [
    F.col(f"`{source_column}`").alias(target_column)
    for source_column, target_column in column_mapping.items()]

    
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
    dataset_key: str,
    source_cfg: dict[str, Any],
    source_base_path: str,
    target_table: str,
    env: str,
    write_mode: str = "append",
    enable_cdf: bool = True,
) -> DataFrame:
    """Read a single raw dataset defined in `file_sources`, map columns, and write Bronze table."""
    file_name = source_cfg["file_name"]
    file_format = source_cfg["format"]
    options = source_cfg.get("options") or {}
    column_mapping = source_cfg.get("column_mapping") or {}

    source_path = f"{source_base_path.rstrip('/')}/{file_name}"
    logger.info(
        "Ingesting '%s' from '%s' (format=%s) -> %s",
        dataset_key,
        source_path,
        file_format,
        target_table,
    )

    df_raw = rawDataReader(
        spark=spark,
        format=file_format,
        path=source_path,
        options=options,
    )
    df_mapped = apply_column_mapping(df_raw, column_mapping, dataset_key)
    df_bronze = attach_bronze_metadata(df_mapped, source_path, env)

    write_table(df_bronze, target_table, mode=write_mode, enable_cdf=enable_cdf)
    logger.info("Count of rows in '%s': %d", target_table, count_rows(spark, target_table))
    logger.info("Ingested Bronze dataset '%s' -> %s", dataset_key, target_table)
    return df_bronze
