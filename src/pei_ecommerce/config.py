"""JSON configuration loader, deep-merger, and validator for dev/qa/prod environments."""

from __future__ import annotations

import copy
import importlib.resources
import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from pei_ecommerce.exceptions import ConfigError

SUPPORTED_ENVIRONMENTS = frozenset({"dev", "qa", "prod"})
SUPPORTED_TABLE_FORMATS = frozenset({"delta", "parquet"})
SUPPORTED_WRITE_MODES = frozenset({"overwrite", "append"})


@dataclass(frozen=True)
class SchemasConfig:
    bronze: str
    silver: str
    gold: str


@dataclass(frozen=True)
class StorageConfig:
    source_base_path: str
    quarantine_base_path: str


@dataclass(frozen=True)
class SourceDatasetConfig:
    file_name: str
    format: str
    options: dict[str, str] = field(default_factory=dict)
    column_mapping: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class SourcesConfig:
    orders: SourceDatasetConfig
    customers: SourceDatasetConfig
    products: SourceDatasetConfig


@dataclass(frozen=True)
class TablesConfig:
    bronze_orders: str
    bronze_customers: str
    bronze_products: str
    silver_customers: str
    silver_products: str
    silver_orders: str
    gold_agg_profit: str
    gold_profit_by_year: str
    gold_profit_by_year_category: str
    gold_profit_by_customer: str
    gold_profit_by_customer_year: str
    quarantine_orders: str
    quarantine_customers: str
    quarantine_products: str


@dataclass(frozen=True)
class TransformationsConfig:
    date_format: str
    profit_decimal_places: int
    unknown_placeholder: str
    broadcast_dimensions: bool
    table_format: str
    write_mode: str
    use_catalog_namespace: bool
    liquid_clustering: dict[str, list[str]] = field(default_factory=dict)


@dataclass(frozen=True)
class DataQualityConfig:
    quarantine_enabled: bool
    fail_on_error: bool
    min_row_count: int
    invalid_phone_tokens: tuple[str, ...]


@dataclass(frozen=True)
class PipelineConfig:
    """Immutable, validated configuration object for all pipeline stages."""

    project_name: str
    environment: str
    catalog: str
    schemas: SchemasConfig
    storage: StorageConfig
    sources: SourcesConfig
    tables: TablesConfig
    transformations: TransformationsConfig
    data_quality: DataQualityConfig

    def schema_namespace(self, layer: str) -> str:
        """Return '<catalog>.<schema>' (Unity Catalog) or '<schema>' (local Spark)."""
        schema_name = getattr(self.schemas, layer, None)
        if not schema_name:
            raise ConfigError(f"Unknown medallion layer: '{layer}'")
        if self.transformations.use_catalog_namespace:
            return f"{self.catalog}.{schema_name}"
        return schema_name

    def full_table_name(self, layer: str, table_key: str) -> str:
        """Return fully qualified table identifier for a layer and config table key."""
        table_name = getattr(self.tables, table_key, None)
        if not table_name:
            raise ConfigError(f"Unknown table key: '{table_key}'")
        return f"{self.schema_namespace(layer)}.{table_name}"

    def source_file_path(self, dataset_key: str) -> str:
        """Return resolved source path for 'orders', 'customers', or 'products'."""
        dataset_cfg: SourceDatasetConfig | None = getattr(self.sources, dataset_key, None)
        if dataset_cfg is None:
            raise ConfigError(f"Unknown source dataset key: '{dataset_key}'")
        base = self.storage.source_base_path.rstrip("/")
        return f"{base}/{dataset_cfg.file_name}"


def deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    """Recursively merge two dictionaries without mutating inputs."""
    merged = copy.deepcopy(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _read_json_file(path: Path) -> dict[str, Any]:
    if not path.exists():
        raise ConfigError(f"Configuration file not found: {path}")
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"Invalid JSON in configuration file {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ConfigError(f"Configuration root must be a JSON object in {path}")
    return data


def _read_packaged_json(filename: str) -> dict[str, Any]:
    """Read a JSON config bundled inside the wheel or fallback to repo config/ dir."""
    try:
        resource = importlib.resources.files("pei_ecommerce.configs").joinpath(filename)
        if resource.is_file():
            return json.loads(resource.read_text(encoding="utf-8"))
    except (ModuleNotFoundError, FileNotFoundError):
        pass

    # Fallback for editable/source checkout runs outside built wheel
    repo_config = Path(__file__).resolve().parents[2] / "config" / filename
    return _read_json_file(repo_config)


def _validate_raw_config(raw: dict[str, Any]) -> None:
    required_top = [
        "project_name",
        "environment",
        "catalog",
        "schemas",
        "storage",
        "sources",
        "tables",
        "transformations",
        "data_quality",
    ]
    missing = [key for key in required_top if key not in raw]
    if missing:
        raise ConfigError(f"Missing required top-level config sections: {missing}")

    env = raw["environment"]
    if env not in SUPPORTED_ENVIRONMENTS:
        raise ConfigError(
            f"Unsupported environment '{env}'. Expected one of {sorted(SUPPORTED_ENVIRONMENTS)}."
        )

    if not raw["catalog"] or not str(raw["catalog"]).strip():
        raise ConfigError("Config field 'catalog' must be a non-empty string.")

    transforms = raw["transformations"]
    decimals = transforms.get("profit_decimal_places")
    if not isinstance(decimals, int) or decimals < 0 or decimals > 6:
        raise ConfigError(
            f"'transformations.profit_decimal_places' must be an int in [0, 6], got {decimals!r}"
        )

    table_format = transforms.get("table_format")
    if table_format not in SUPPORTED_TABLE_FORMATS:
        raise ConfigError(
            f"Unsupported table_format '{table_format}'. "
            f"Expected one of {sorted(SUPPORTED_TABLE_FORMATS)}."
        )

    write_mode = transforms.get("write_mode")
    if write_mode not in SUPPORTED_WRITE_MODES:
        raise ConfigError(
            f"Unsupported write_mode '{write_mode}'. "
            f"Expected one of {sorted(SUPPORTED_WRITE_MODES)}."
        )

    dq = raw["data_quality"]
    if not isinstance(dq.get("min_row_count"), int) or dq["min_row_count"] < 0:
        raise ConfigError("'data_quality.min_row_count' must be a non-negative integer.")


def _parse_source(cfg: dict[str, Any]) -> SourceDatasetConfig:
    return SourceDatasetConfig(
        file_name=str(cfg["file_name"]),
        format=str(cfg["format"]).lower(),
        options={str(k): str(v) for k, v in cfg.get("options", {}).items()},
        column_mapping={str(k): str(v) for k, v in cfg.get("column_mapping", {}).items()},
    )


def load_config(
    env: str = "dev",
    config_path: str | Path | None = None,
    base_config_path: str | Path | None = None,
    overrides: dict[str, Any] | None = None,
) -> PipelineConfig:
    """Load, merge, validate, and return a typed PipelineConfig.

    Resolution precedence (lowest -> highest):
      1. base.json (from base_config_path, sibling of config_path, or packaged defaults)
      2. <env>.json (from config_path if provided, else packaged config/<env>.json)
      3. Runtime overrides dictionary (e.g., CLI flags from Databricks Job parameters)
    """
    env_normalized = env.strip().lower()
    if env_normalized not in SUPPORTED_ENVIRONMENTS:
        raise ConfigError(
            f"Unsupported environment '{env}'. Expected one of {sorted(SUPPORTED_ENVIRONMENTS)}."
        )

    if base_config_path is not None:
        base_dict = _read_json_file(Path(base_config_path))
    elif config_path is not None and (Path(config_path).parent / "base.json").exists():
        base_dict = _read_json_file(Path(config_path).parent / "base.json")
    else:
        base_dict = _read_packaged_json("base.json")

    if config_path is not None:
        env_dict = _read_json_file(Path(config_path))
    else:
        env_dict = _read_packaged_json(f"{env_normalized}.json")

    merged = deep_merge(base_dict, env_dict)
    merged["environment"] = env_normalized

    if overrides:
        merged = deep_merge(merged, overrides)

    _validate_raw_config(merged)

    try:
        schemas = SchemasConfig(**merged["schemas"])
        storage = StorageConfig(**merged["storage"])
        sources = SourcesConfig(
            orders=_parse_source(merged["sources"]["orders"]),
            customers=_parse_source(merged["sources"]["customers"]),
            products=_parse_source(merged["sources"]["products"]),
        )
        tables = TablesConfig(**merged["tables"])
        transforms_raw = merged["transformations"]
        transformations = TransformationsConfig(
            date_format=str(transforms_raw["date_format"]),
            profit_decimal_places=int(transforms_raw["profit_decimal_places"]),
            unknown_placeholder=str(transforms_raw["unknown_placeholder"]),
            broadcast_dimensions=bool(transforms_raw["broadcast_dimensions"]),
            table_format=str(transforms_raw["table_format"]).lower(),
            write_mode=str(transforms_raw["write_mode"]).lower(),
            use_catalog_namespace=bool(transforms_raw.get("use_catalog_namespace", True)),
            liquid_clustering={
                str(k): [str(c) for c in v]
                for k, v in transforms_raw.get("liquid_clustering", {}).items()
            },
        )
        dq_raw = merged["data_quality"]
        data_quality = DataQualityConfig(
            quarantine_enabled=bool(dq_raw["quarantine_enabled"]),
            fail_on_error=bool(dq_raw["fail_on_error"]),
            min_row_count=int(dq_raw["min_row_count"]),
            invalid_phone_tokens=tuple(str(t) for t in dq_raw.get("invalid_phone_tokens", [])),
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise ConfigError(f"Failed to parse configuration structure: {exc}") from exc

    return PipelineConfig(
        project_name=str(merged["project_name"]),
        environment=str(merged["environment"]),
        catalog=str(merged["catalog"]),
        schemas=schemas,
        storage=storage,
        sources=sources,
        tables=tables,
        transformations=transformations,
        data_quality=data_quality,
    )
