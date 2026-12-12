"""Shared PySpark and configuration fixtures for unit and E2E tests."""

from __future__ import annotations

import os
import sys
import uuid
from pathlib import Path
from typing import Any, Callable

import pytest
from pyspark.sql import SparkSession

from pei_ecommerce.config import PipelineConfig, load_config

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark(tmp_path_factory: pytest.TempPathFactory) -> SparkSession:
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    warehouse_dir = tmp_path_factory.mktemp("spark_warehouse")
    session = (
        SparkSession.builder.master("local[2]")
        .appName("pei_ecommerce_pytest")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.default.parallelism", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture
def make_local_config(tmp_path: Path) -> Callable[..., PipelineConfig]:
    """Factory returning an isolated local PipelineConfig backed by Parquet tables."""

    def _factory(
        env: str = "dev",
        source_base_path: str | Path | None = None,
        fail_on_error: bool = False,
        extra_overrides: dict[str, Any] | None = None,
    ) -> PipelineConfig:
        suffix = uuid.uuid4().hex[:8]
        overrides: dict[str, Any] = {
            "schemas": {
                "bronze": f"bronze_{suffix}",
                "silver": f"silver_{suffix}",
                "gold": f"gold_{suffix}",
            },
            "storage": {
                "source_base_path": str(source_base_path or REPO_ROOT),
                "quarantine_base_path": str(tmp_path / f"quarantine_{suffix}"),
            },
            "transformations": {
                "table_format": "parquet",
                "use_catalog_namespace": False,
                "broadcast_dimensions": True,
            },
            "data_quality": {
                "fail_on_error": fail_on_error,
                "quarantine_enabled": True,
            },
        }
        if extra_overrides:
            for k, v in extra_overrides.items():
                if isinstance(v, dict) and isinstance(overrides.get(k), dict):
                    overrides[k].update(v)
                else:
                    overrides[k] = v

        return load_config(env=env, overrides=overrides)

    return _factory
