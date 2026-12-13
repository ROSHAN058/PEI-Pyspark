import os
from pathlib import Path
from pyspark.sql import SparkSession,DataFrame
from pyspark.sql.types import StringType, StructField, StructType

from pei_ecommerce.common import logging_utils
from pei_ecommerce.common.config import PipelineConfig
from pei_ecommerce.common.exceptions import IngestionError, TransformationError

logger = logging_utils.get_logger(__name__)

RAW_ORDERS_SOURCE_SCHEMA = StructType(
    [
        StructField("Row ID", StringType(), True),
        StructField("Order ID", StringType(), True),
        StructField("Order Date", StringType(), True),
        StructField("Ship Date", StringType(), True),
        StructField("Ship Mode", StringType(), True),
        StructField("Customer ID", StringType(), True),
        StructField("Product ID", StringType(), True),
        StructField("Quantity", StringType(), True),
        StructField("Price", StringType(), True),
        StructField("Discount", StringType(), True),
        StructField("Profit", StringType(), True),
    ]
)

RAW_CUSTOMERS_SOURCE_SCHEMA = StructType(
    [
        StructField("Customer ID", StringType(), True),
        StructField("Customer Name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("Segment", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("City", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Postal Code", StringType(), True),
        StructField("Region", StringType(), True),
    ]
)

RAW_PRODUCTS_SOURCE_SCHEMA = StructType(
    [
        StructField("Product ID", StringType(), True),
        StructField("Category", StringType(), True),
        StructField("Sub-Category", StringType(), True),
        StructField("Product Name", StringType(), True),
        StructField("State", StringType(), True),
        StructField("Price per product", StringType(), True),
    ]
)        

def get_spark_session(
    app_name: str = "pei_ecommerce_sales",
    profile: str | None = None,
    cluster_id: str | None = None,
    serverless: bool = True,
    use_databricks_connect: bool = True,
) -> SparkSession:
    """Return a SparkSession that works both on Databricks and locally via Databricks Connect.

    Resolution order:
      1. Active SparkSession (Databricks notebooks, Lakeflow Jobs, or pytest fixture).
      2. Databricks runtime (Classic or Serverless) via SparkSession.builder.getOrCreate().
      3. Local Databricks Connect via DatabricksSession (serverless or classic cluster_id).
      4. Local PySpark fallback when databricks-connect is not installed or disabled.
    """
    excel_jar = str(Path("./libs/dev.mauch_spark-excel_2.13-4.2.0_0.34.1-prerelease37.jar").resolve())
    active = SparkSession.getActiveSession()
    if active is not None:
        return active

    # Running inside Databricks (Serverless or Classic runtime)
    if os.environ.get("DATABRICKS_RUNTIME_VERSION"):
        logger.info("Detected Databricks runtime; using native SparkSession.")
        return SparkSession.builder.config("spark.jars", excel_jar).getOrCreate()

    # Running locally with Databricks Connect
    if use_databricks_connect:
        try:
            from databricks.connect import DatabricksSession

            builder = DatabricksSession.builder
            resolved_profile = profile or os.environ.get("DATABRICKS_CONFIG_PROFILE")
            if resolved_profile:
                builder = builder.profile(resolved_profile)

            if cluster_id:
                logger.info("Connecting via Databricks Connect (cluster_id=%s)", cluster_id)
                builder = builder.clusterId(cluster_id)
            elif serverless:
                logger.info("Connecting via Databricks Connect (serverless=True)")
                builder = builder.serverless(True)

            return builder.config("spark.jars", excel_jar).getOrCreate()
        except ImportError:
            logger.warning("databricks-connect not installed; falling back to local SparkSession.")

    # Local PySpark fallback (e.g. offline unit tests or local runs with libs/*.jar)
    logger.info("Creating local SparkSession (app_name=%s)", app_name)
    
    spark = (
        SparkSession.builder
        .appName("PEI_Ecommerce_Sales")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.jars", excel_jar)
        .getOrCreate()
    )

    print("Spark version:", spark.version)
    return spark

def ensure_schemas(spark: SparkSession, config: PipelineConfig) -> None:
    """Create Bronze, Silver, and Gold schemas idempotently."""
    for layer in ("bronze", "silver", "gold"):
        namespace = config.schema_namespace(layer)
        logger.info("Ensuring schema exists: %s", namespace)
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {namespace}")



def rawDataReader(
    spark: SparkSession,
    format: str,
    path: str,
    options: dict[str, str] | None = None,
) -> DataFrame:
    try:
        df = spark.read.format(format)\
        .option(*options) \
        .load(path)
    except Exception as exc:
        raise IngestionError(f"Failed to read dataset from '{path}': {exc}") from exc
    return df


def write_table(
    df: DataFrame,
    full_table_name: str,
    mode: str,
) -> None:
    """Write a DataFrame to a managed Delta or Parquet table with optional Liquid Clustering."""
   
    logger.info(
        "Writing table %s (format=%s, mode=%s, cluster_by=%s)",
        full_table_name,
        'delta',
        mode,
        
    )
    try:
        writer = df.write.format('delta').mode(mode)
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
