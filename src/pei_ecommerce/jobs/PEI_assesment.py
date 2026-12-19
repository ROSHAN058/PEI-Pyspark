# Databricks notebook source
# MAGIC %md
# MAGIC # PEI E-commerce Sales — Single-Notebook End-to-End Test
# MAGIC
# MAGIC Executes the modular **Bronze → Silver → Order Information → Gold → SQL Analytics**
# MAGIC pipeline using the production modules (`pei_ecommerce.transforms.bronze` &
# MAGIC `pei_ecommerce.transforms.silver`) driven by `pei_config.json`.

# COMMAND ----------

import sys
from pathlib import Path

# Allow running directly from repo/Workspace without reinstalling the wheel
_src_dir = Path(__file__).resolve().parents[2] if "__file__" in globals() else Path("src").resolve()
if _src_dir.is_dir() and str(_src_dir) not in sys.path:
    sys.path.insert(0, str(_src_dir))

from pyspark.sql import functions as F

from pei_ecommerce.common.quality import Check, run_checks
from pei_ecommerce.common.spark_utlis import read_table, write_table
from pei_ecommerce.common.utils import get_spark_session, load_config
from pei_ecommerce.transforms.bronze import ingest_raw_dataset
from pei_ecommerce.transforms.silver import run_silver

# COMMAND ----------

# --- Pipeline configuration (single source of truth from pei_config.json) -----
ENV = "dev"  # Change to "qa" or "prod" as needed

config = load_config()
spark = get_spark_session()

CATALOG = config["catalog"][ENV]
BRONZE_SCHEMA = config["schemas"]["bronze"]
SILVER_SCHEMA = config["schemas"]["silver"]
GOLD_SCHEMA = config["schemas"]["gold"]
SOURCE_BASE_PATH = config["source_landing_path"][ENV]

TX_CFG = config.get("transformations", {})
DQ_CFG = config.get("data_quality", {})
PROFIT_DECIMALS = TX_CFG.get("profit_decimal_places", 2)
BRONZE_WRITE_MODE = TX_CFG.get("write_mode", "append")
ENABLE_BRONZE_CDF = TX_CFG.get("enable_bronze_cdf", True)
INVALID_PHONE_TOKENS = DQ_CFG.get("invalid_phone_tokens", ())


def table_fqn(layer: str, key: str, default_prefix: str) -> str:
    schema = config["schemas"][layer]
    tbl = config["tables"].get(f"{layer}_{key}", f"{default_prefix}_{key}")
    return f"{CATALOG}.{schema}.{tbl}"


for schema in (BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

TBL_RAW_ORDERS = table_fqn("bronze", "orders", "raw")
TBL_RAW_CUSTOMERS = table_fqn("bronze", "customers", "raw")
TBL_RAW_PRODUCTS = table_fqn("bronze", "products", "raw")

TBL_SILVER_CUSTOMERS = table_fqn("silver", "customers", "enriched")
TBL_SILVER_PRODUCTS = table_fqn("silver", "products", "enriched")
TBL_SILVER_ORDERS = table_fqn("silver", "orders", "enriched")
TBL_SILVER_ORDER_INFO = table_fqn("silver", "order_info", "order_information")

TBL_GOLD_AGG_PROFIT = f"{CATALOG}.{GOLD_SCHEMA}.{config['tables']['gold_agg_profit']}"

print(f"Spark version: {spark.version} | Env: {ENV} | Catalog: {CATALOG}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 1: Bronze Raw Ingestion (`orders`, `customers`, `products`)

# COMMAND ----------

bronze_dfs = {}
for dataset_key, source_cfg in config["file_sources"].items():
    target_table = table_fqn("bronze", dataset_key, "raw")
    bronze_dfs[dataset_key] = ingest_raw_dataset(
        spark=spark,
        dataset_key=dataset_key,
        source_cfg=source_cfg,
        source_base_path=SOURCE_BASE_PATH,
        target_table=target_table,
        env=ENV,
        write_mode=BRONZE_WRITE_MODE,
        enable_cdf=ENABLE_BRONZE_CDF,
    )

for name, df in bronze_dfs.items():
    print(f"\n--- Bronze: {name} ---")
    df.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 2: Silver Enriched Tables (`customers`, `products`, `orders`)

# COMMAND ----------

silver_dfs = {}
for dataset_key in ("customers", "products", "orders"):
    silver_dfs[dataset_key] = run_silver(
        spark=spark,
        source_table=table_fqn("bronze", dataset_key, "raw"),
        target_table=table_fqn("silver", dataset_key, "enriched"),
        source_name=dataset_key,
        write_mode="overwrite",
        invalid_phone_tokens=INVALID_PHONE_TOKENS,
        profit_decimals=PROFIT_DECIMALS,
    )

for name, df in silver_dfs.items():
    print(f"\n--- Silver: {name} ---")
    df.show(5, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 3: Silver Master Order Information (`order_information`)
# MAGIC - Profit rounded to 2 decimal places
# MAGIC - Enriched with Customer `customer_name`, `country`
# MAGIC - Enriched with Product `category`, `sub_category`

# COMMAND ----------

df_order_info = run_silver(
    spark=spark,
    source_table=TBL_SILVER_ORDERS,
    target_table=TBL_SILVER_ORDER_INFO,
    source_name="order_info",
    customers_table=TBL_SILVER_CUSTOMERS,
    products_table=TBL_SILVER_PRODUCTS,
    write_mode="overwrite",
    profit_decimals=PROFIT_DECIMALS,
)

df_order_info.select(
    "order_id",
    "order_date",
    "order_year",
    "customer_name",
    "country",
    "category",
    "sub_category",
    "profit",
).show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 4: Gold Profit Aggregation (`agg_profit`)

# COMMAND ----------

df_agg_profit = (
    read_table(spark, TBL_SILVER_ORDER_INFO)
    .groupBy("order_year", "category", "sub_category", "customer_id", "customer_name")
    .agg(
        F.round(F.sum("profit"), PROFIT_DECIMALS).alias("total_profit"),
        F.round(F.avg("profit"), PROFIT_DECIMALS).alias("avg_profit"),
        F.round(F.min("profit"), PROFIT_DECIMALS).alias("min_profit"),
        F.round(F.max("profit"), PROFIT_DECIMALS).alias("max_profit"),
        F.count("row_id").alias("order_line_count"),
    )
    .orderBy("order_year", "category", "sub_category", "customer_id")
    .withColumn("_processed_at", F.current_timestamp())
)

write_table(df_agg_profit, TBL_GOLD_AGG_PROFIT, mode="overwrite")
df_agg_written = read_table(spark, TBL_GOLD_AGG_PROFIT)
run_checks(
    df_agg_written,
    dataset=TBL_GOLD_AGG_PROFIT,
    min_rows=1,
    checks=[Check("null_total_profit", F.col("total_profit").isNull(), fail=True)],
)
df_agg_written.show(10, truncate=False)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Task 5: Required SQL Profit Aggregates

# COMMAND ----------

# 1. Profit by Year
spark.sql(f"""
    SELECT order_year, ROUND(SUM(total_profit), {PROFIT_DECIMALS}) AS total_profit
    FROM {TBL_GOLD_AGG_PROFIT}
    GROUP BY order_year
    ORDER BY order_year
""").show(truncate=False)

# COMMAND ----------

# 2. Profit by Year + Product Category
spark.sql(f"""
    SELECT order_year, category, ROUND(SUM(total_profit), {PROFIT_DECIMALS}) AS total_profit
    FROM {TBL_GOLD_AGG_PROFIT}
    GROUP BY order_year, category
    ORDER BY order_year, category
""").show(truncate=False)

# COMMAND ----------

# 3. Profit by Customer
spark.sql(f"""
    SELECT customer_id, customer_name, ROUND(SUM(total_profit), {PROFIT_DECIMALS}) AS total_profit
    FROM {TBL_GOLD_AGG_PROFIT}
    GROUP BY customer_id, customer_name
    ORDER BY total_profit DESC, customer_id
""").show(10, truncate=False)

# COMMAND ----------

# 4. Profit by Customer + Year
spark.sql(f"""
    SELECT customer_id, customer_name, order_year, ROUND(SUM(total_profit), {PROFIT_DECIMALS}) AS total_profit
    FROM {TBL_GOLD_AGG_PROFIT}
    GROUP BY customer_id, customer_name, order_year
    ORDER BY customer_id, order_year
""").show(10, truncate=False)
