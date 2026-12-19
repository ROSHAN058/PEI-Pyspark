"""Bronze layer: config-driven raw source dataset ingestion into managed tables."""
from pei_ecommerce.common.exceptions import IngestionError, TransformationError
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions  import col, current_timestamp, lit, regexp_replace, trim,lit
from pyspark.sql.types import (
    StructField,
    StructType
)
from pei_ecommerce.common.exceptions import IngestionError
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import TYPE_MAP,normalize_excel_options

logger = get_logger(__name__)


def build_struct_type(schema_cfg: dict[str, str]) -> StructType:
    """Convert a JSON `{column_name: type_name}` mapping into a PySpark StructType."""
    fields: list[StructField] = []
    for col_name, type_name in schema_cfg.items():
        spark_type = TYPE_MAP.get(type_name.lower().strip())
        if spark_type is None:
            raise IngestionError(
                f"Unsupported schema type '{type_name}' for column '{col_name}'. "
                f"Supported types: {sorted(TYPE_MAP)}"
            )
        fields.append(StructField(col_name, spark_type, True))
    return StructType(fields)


def rawDataReader(
    spark: SparkSession,
    format: str,
    path: str,
    options: dict[str, str] | None = None,
    schema: StructType | dict[str, str] | None = None,
) -> DataFrame:
    try:
        opts = dict(options) if options else {}
        if format.lower() == "excel":
            opts = normalize_excel_options(spark, opts)

        reader = spark.read.format(format)
        if schema is not None:
            resolved_schema = build_struct_type(schema) if isinstance(schema, dict) else schema
            reader = reader.schema(resolved_schema)
        if opts:
            reader = reader.options(**opts)
        df = reader.load(path)
    except Exception as exc:
        raise IngestionError(f"Failed to read dataset from '{path}': {exc}") from exc
    return df


def write_table(
    df: DataFrame,
    full_table_name: str,
    mode: str,
    enable_cdf: bool = False,
) -> None:
    """Write a DataFrame to a managed Delta table, optionally enabling Change Data Feed (CDF)."""
    logger.info(
        "Writing table %s (format=%s, mode=%s, enable_cdf=%s)",
        full_table_name,
        "delta",
        mode,
        enable_cdf,
    )
    try:
        if enable_cdf:
            spark = df.sparkSession
            if not spark.catalog.tableExists(full_table_name):
                (
                    df.writeTo(full_table_name)
                    .using("delta")
                    .tableProperty("delta.enableChangeDataFeed", "true")
                    .create()
                )
                return

            spark.sql(
                f"ALTER TABLE {full_table_name} "
                "SET TBLPROPERTIES (delta.enableChangeDataFeed = true)"
            )

        writer = df.write.format("delta").mode(mode)
        if mode == "overwrite":
            writer = writer.option("overwriteSchema", "true")

        writer.saveAsTable(full_table_name)
    except Exception as exc:
        raise TransformationError(f"Failed to write table '{full_table_name}': {exc}") from exc


def read_table(spark: SparkSession, full_table_name: str) -> DataFrame:
    """Read a managed table by its fully qualified name."""
    logger.info("Reading table %s", full_table_name)
    try:
        return spark.table(full_table_name)
    except Exception as exc:
        raise TransformationError(f"Failed to read table '{full_table_name}': {exc}") from exc

def count_rows(spark: SparkSession, full_table_name: str) -> int:
    """Count the number of rows in a DataFrame."""
    try:
        return spark.sql(f"select count(1) from {full_table_name}").collect()[0][0]
    except Exception as exc:
        raise TransformationError(f"Failed to count rows in DataFrame: {exc}") from exc

def apply_column_mapping(
    df: DataFrame,
    column_mapping: dict[str, str],
) -> DataFrame:
    """Rename raw source columns to standardized snake_case names driven by JSON config."""
    if not column_mapping:
        return df

    select_exprs = [
    col(f"`{source_column}`").alias(target_column)
    for source_column, target_column in column_mapping.items()]

    
    return df.select(*select_exprs)


def attach_metadata(df: DataFrame, source_path: str, env: str) -> DataFrame:
    """Attach standard ingestion audit metadata columns."""
    return (
        df.withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", lit(source_path))
        .withColumn("_env", lit(env))
    )


def replace_placeholder(
    column_or_name: Column | str,
    overrides: dict[str, str] | None,
) -> Column:
    """Apply ordered regex replacements to a Spark Column (or column name)."""
    name_expr = col(column_or_name) if isinstance(column_or_name, str) else column_or_name
    if not overrides:
        return name_expr

    for old_val, new_val in overrides.items():
        name_expr = regexp_replace(name_expr, old_val, new_val)
    return trim(name_expr)