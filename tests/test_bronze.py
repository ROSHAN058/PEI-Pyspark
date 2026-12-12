"""Unit tests for Bronze raw ingestion layer."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from pei_ecommerce.exceptions import IngestionError
from pei_ecommerce.transforms.bronze import apply_column_mapping, run_bronze_ingestion


def test_bronze_ingestion_reads_real_source_files(spark: SparkSession, make_local_config) -> None:
    config = make_local_config(env="dev")
    dfs = run_bronze_ingestion(spark, config)

    assert set(dfs.keys()) == {"orders", "customers", "products"}
    assert dfs["orders"].count() == 9994
    assert dfs["customers"].count() == 793
    assert dfs["products"].count() == 1851

    # Verify standardized snake_case columns and metadata exist
    for key, df in dfs.items():
        assert "_ingested_at" in df.columns
        assert "_source_file" in df.columns
        assert "_env" in df.columns
        assert df.select("_env").first()[0] == "dev", f"Unexpected _env for {key}"

    assert "row_id" in dfs["orders"].columns
    assert "customer_name" in dfs["customers"].columns
    assert "sub_category" in dfs["products"].columns


def test_bronze_ingestion_missing_file_raises(
    spark: SparkSession, tmp_path: Path, make_local_config
) -> None:
    config = make_local_config(env="dev", source_base_path=tmp_path)
    with pytest.raises(IngestionError, match="Source file not found"):
        run_bronze_ingestion(spark, config, datasets=["orders"])


def test_apply_column_mapping_missing_column_raises(spark: SparkSession, make_local_config) -> None:
    config = make_local_config(env="dev")
    df_bad = spark.createDataFrame([("1", "O-1")], ["Row ID", "Order ID"])
    with pytest.raises(IngestionError, match="missing expected columns"):
        apply_column_mapping(df_bad, config.sources.orders, "orders")
