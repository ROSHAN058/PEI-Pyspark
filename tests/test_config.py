"""Tests for JSON config loading, environment overrides, validation, and DABs YAML integrity."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
import yaml

from pei_ecommerce.config import load_config
from pei_ecommerce.exceptions import ConfigError
from pei_ecommerce.jobs.cli import build_base_parser, parse_args_and_load_config


@pytest.mark.parametrize(
    ("env", "expected_catalog", "expected_fail_on_error"),
    [
        ("dev", "pei_dev", False),
        ("qa", "pei_qa", True),
        ("prod", "pei_prod", True),
    ],
)
def test_load_env_configs(env: str, expected_catalog: str, expected_fail_on_error: bool) -> None:
    cfg = load_config(env=env)
    assert cfg.environment == env
    assert cfg.catalog == expected_catalog
    assert cfg.data_quality.fail_on_error is expected_fail_on_error
    assert cfg.transformations.profit_decimal_places == 2
    assert cfg.full_table_name("bronze", "bronze_orders") == f"{expected_catalog}.bronze.raw_orders"
    assert cfg.full_table_name("silver", "silver_orders") == f"{expected_catalog}.silver.enriched_orders"
    assert cfg.full_table_name("gold", "gold_agg_profit") == f"{expected_catalog}.gold.agg_profit"


def test_load_external_config_file_with_overrides(tmp_path: Path) -> None:
    custom = tmp_path / "qa.json"
    custom.write_text(
        json.dumps(
            {
                "environment": "qa",
                "catalog": "custom_qa_cat",
                "transformations": {"profit_decimal_places": 3},
            }
        ),
        encoding="utf-8",
    )
    cfg = load_config(
        env="qa",
        config_path=custom,
        overrides={"storage": {"source_base_path": "/Volumes/custom_qa_cat/bronze/raw_landing"}},
    )
    assert cfg.catalog == "custom_qa_cat"
    assert cfg.transformations.profit_decimal_places == 3
    assert cfg.source_file_path("orders") == "/Volumes/custom_qa_cat/bronze/raw_landing/Orders.json"


def test_cli_arg_parsing_overrides() -> None:
    parser = build_base_parser("test")
    _, cfg = parse_args_and_load_config(
        parser,
        [
            "--env",
            "prod",
            "--catalog",
            "pei_prod_override",
            "--source-base-path",
            "/tmp/data",
            "--table-format",
            "parquet",
            "--no-catalog-namespace",
        ],
    )
    assert cfg.environment == "prod"
    assert cfg.catalog == "pei_prod_override"
    assert cfg.storage.source_base_path == "/tmp/data"
    assert cfg.transformations.table_format == "parquet"
    assert cfg.transformations.use_catalog_namespace is False
    assert cfg.full_table_name("gold", "gold_agg_profit") == "gold.agg_profit"


def test_invalid_environment_raises() -> None:
    with pytest.raises(ConfigError, match="Unsupported environment"):
        load_config(env="staging")


def test_missing_config_file_raises(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="Configuration file not found"):
        load_config(env="dev", config_path=tmp_path / "missing.json")


def test_invalid_decimal_places_raises() -> None:
    with pytest.raises(ConfigError, match="profit_decimal_places"):
        load_config(env="dev", overrides={"transformations": {"profit_decimal_places": -1}})


def test_invalid_table_format_raises() -> None:
    with pytest.raises(ConfigError, match="Unsupported table_format"):
        load_config(env="dev", overrides={"transformations": {"table_format": "iceberg"}})


def test_databricks_bundle_yaml_structure(repo_root: Path) -> None:
    bundle = yaml.safe_load((repo_root / "databricks.yml").read_text(encoding="utf-8"))
    assert bundle["bundle"]["name"] == "pei-ecommerce-sales"
    assert bundle["artifacts"]["python_artifact"]["type"] == "whl"
    assert set(bundle["targets"].keys()) == {"dev", "qa", "prod"}
    assert bundle["targets"]["dev"]["mode"] == "development"
    assert bundle["targets"]["qa"]["mode"] == "development"
    assert bundle["targets"]["prod"]["mode"] == "production"
    assert bundle["targets"]["prod"]["variables"]["schedule_pause_status"] == "UNPAUSED"
    assert bundle["targets"]["dev"]["variables"]["schedule_pause_status"] == "PAUSED"

    job_doc = yaml.safe_load(
        (repo_root / "resources/pei_ecommerce_etl.job.yml").read_text(encoding="utf-8")
    )
    job = job_doc["resources"]["jobs"]["pei_ecommerce_etl_job"]
    # Serverless compliance: no classic cluster blocks
    assert "job_clusters" not in job
    assert "environments" in job
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert set(tasks.keys()) == {
        "ingest_bronze_raw",
        "transform_silver_customers",
        "transform_silver_products",
        "transform_silver_orders",
        "aggregate_gold_profit",
        "run_sql_analytics",
    }
    # Verify every dependency references a valid task_key and uses python_wheel_task
    for task in tasks.values():
        assert "python_wheel_task" in task
        assert task["python_wheel_task"]["package_name"] == "pei_ecommerce"
        assert task["environment_key"] == "pei_wheel_env"
        for dep in task.get("depends_on", []):
            assert dep["task_key"] in tasks
