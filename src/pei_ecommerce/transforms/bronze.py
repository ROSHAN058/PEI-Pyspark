
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.spark_utlis import rawDataReader, apply_column_mapping, attach_metadata, count_rows,write_table

logger = get_logger(__name__)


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
    schema_cfg = source_cfg.get("schema")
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
        schema=schema_cfg,
    )
    df_mapped = apply_column_mapping(df_raw, column_mapping)
    df_bronze = attach_metadata(df_mapped, source_path, env)

    write_table(df_bronze, target_table, mode=write_mode, enable_cdf=enable_cdf)
    logger.info("Count of rows in '%s': %d", target_table, count_rows(spark, target_table))
    logger.info("Ingested Bronze dataset '%s' -> %s", dataset_key, target_table)
    return df_bronze
