import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)
import json
from pei_ecommerce.common import logging_utils


logger = logging_utils.get_logger(__name__)

TYPE_MAP = {
    "string": StringType(),
    "int": IntegerType(),
    "integer": IntegerType(),
    "long": LongType(),
    "bigint": LongType(),
    "double": DoubleType(),
    "float": FloatType(),
    "boolean": BooleanType(),
    "bool": BooleanType(),
    "date": DateType(),
    "timestamp": TimestampType(),
}

def load_config():
    """Load config based on environment"""
    # Get the bundle root directory
    bundle_root = Path(__file__).parent.parent.parent
    config_path = bundle_root /"pei_ecommerce"/ "config" / f"pei_config.json"
    
    with open(config_path, 'r') as f:
        return json.load(f)
    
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
        return SparkSession.builder.getOrCreate()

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

            return builder.getOrCreate()
        except ImportError:
            logger.warning("databricks-connect not installed; falling back to local SparkSession.")

    # Local PySpark fallback (e.g. offline unit tests or local runs with libs/*.jar)
    logger.info("Creating local SparkSession (app_name=%s)", app_name)
    
    spark = (
        SparkSession.builder
        .appName("PEI_Ecommerce_Sales")
        .config("spark.jars", excel_jar)
        .getOrCreate()
    )

    print("Spark version:", spark.version)
    return spark


def normalize_excel_options(
    spark: SparkSession,
    options: dict[str, str],
) -> dict[str, str]:
    """Normalize Excel reader options between Databricks native Excel (`headerRows`) and spark-excel (`header`)."""
    opts = dict(options)
    is_databricks = bool(os.environ.get("DATABRICKS_RUNTIME_VERSION")) or (
        type(spark).__module__.startswith("pyspark.sql.connect")
    )

    if is_databricks:
        # Databricks native Excel reader (DBR 17.1+ / Serverless) requires `headerRows`, not `header`
        header_val = opts.pop("header", None)
        if "headerRows" not in opts and str(header_val).lower() == "true":
            opts["headerRows"] = "1"
    else:
        # Local dev.mauch spark-excel JAR expects `header=true`, not `headerRows`
        header_rows = opts.pop("headerRows", None)
        if "header" not in opts and header_rows is not None:
            opts["header"] = "true" if int(header_rows) > 0 else "false"

    return opts