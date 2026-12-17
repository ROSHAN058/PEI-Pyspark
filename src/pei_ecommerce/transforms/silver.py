"""Silver layer: cleansing, deduplication, enrichment, and master orders (pure PySpark API)."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pei_ecommerce.common.exceptions import IngestionError
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.utils import rawDataReader, write_table
from pei_ecommerce.common.quality import DQReport, split_valid_and_quarantine

logger = get_logger(__name__)


def _safe_cast(col_name: str, sql_type: str) -> Column:
    """ANSI-safe cast (returns NULL instead of throwing on Databricks Serverless / Spark 4+)."""
    return F.expr(f"try_cast(trim(`{col_name}`) as {sql_type})")


def _safe_to_date(col_name: str, date_fmt: str) -> Column:
    """ANSI-safe date parsing returning NULL on malformed dates so DQ quarantine captures them."""
    if hasattr(F, "try_to_date"):
        return F.try_to_date(F.trim(F.col(col_name)), date_fmt)
    return F.to_date(F.trim(F.col(col_name)), date_fmt)


def _clean_customer_name_expr(col_name: str = "customer_name"):
    """Unicode-safe cleaning of corrupted customer names (strips digits/symbols, preserves accents)."""
    stripped = F.regexp_replace(F.col(col_name), r"[^\p{L}\s'\-]", "")
    normalized = F.trim(F.regexp_replace(stripped, r"\s+", " "))
    return F.when(normalized == "", F.lit(None).cast("string")).otherwise(normalized)


def _clean_phone_expr(invalid_tokens: tuple[str, ...], col_name: str = "phone"):
    """Clean phone numbers by nullifying Excel formula errors, negative tokens, and short junk."""
    trimmed = F.trim(F.col(col_name))
    upper_tokens = [tok.upper() for tok in invalid_tokens]
    digits_only = F.regexp_replace(trimmed, r"[^0-9]", "")
    is_invalid = (
        trimmed.isNull()
        | (trimmed == "")
        | F.upper(trimmed).isin(upper_tokens)
        | trimmed.rlike(r"^-\d+$")
        | (F.length(digits_only) < 7)
    )
    return F.when(is_invalid, F.lit(None).cast("string")).otherwise(trimmed)


def _clean_postal_code_expr(col_name: str = "postal_code", country_col: str = "country"):
    """Normalize Excel numeric postal codes and restore leading zeros for 5-digit US ZIP codes."""
    stripped = F.regexp_replace(F.trim(F.col(col_name)), r"\.0$", "")
    is_us_short_zip = (F.col(country_col) == F.lit("United States")) & stripped.rlike(r"^\d{1,4}$")
    return (
        F.when(stripped.isNull() | (stripped == ""), F.lit(None).cast("string"))
        .when(is_us_short_zip, F.lpad(stripped, 5, "0"))
        .otherwise(stripped)
    )


def enrich_customers(
    df_raw_customers: DataFrame,
    config: PipelineConfig,
) -> tuple[DataFrame, DataFrame, DQReport]:
    """Clean, standardize, validate, and deduplicate raw customer records (pure PySpark)."""
    cleaned = (
        df_raw_customers.withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("customer_name", _clean_customer_name_expr("customer_name"))
        .withColumn(
            "email",
            F.when(F.trim(F.col("email")) == "", F.lit(None).cast("string")).otherwise(
                F.lower(F.trim(F.col("email")))
            ),
        )
        .withColumn("phone", _clean_phone_expr(config.data_quality.invalid_phone_tokens, "phone"))
        .withColumn("is_valid_phone", F.col("phone").isNotNull())
        .withColumn(
            "address",
            F.trim(F.regexp_replace(F.regexp_replace(F.col("address"), r"[\r\n]+", ", "), r"\s+", " ")),
        )
        .withColumn("segment", F.trim(F.col("segment")))
        .withColumn("country", F.trim(F.col("country")))
        .withColumn("city", F.trim(F.col("city")))
        .withColumn("state", F.trim(F.col("state")))
        .withColumn("postal_code", _clean_postal_code_expr("postal_code", "country"))
        .withColumn("region", F.trim(F.col("region")))
        .withColumn("is_customer_name_missing", F.col("customer_name").isNull())
    )

    valid_df, quarantine_df, report = split_valid_and_quarantine(
        cleaned,
        dataset_name="silver_customers",
        dq_config=config.data_quality,
        required_non_null_cols=["customer_id"],
    )

    # Deterministic deduplication on customer_id (prefer rows with non-null customer_name & phone)
    dedup_window = Window.partitionBy("customer_id").orderBy(
        F.col("customer_name").isNotNull().desc(),
        F.col("is_valid_phone").desc(),
        F.col("email").asc_nulls_last(),
    )
    enriched = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "customer_id",
            "customer_name",
            "email",
            "phone",
            "is_valid_phone",
            "is_customer_name_missing",
            "address",
            "segment",
            "country",
            "city",
            "state",
            "postal_code",
            "region",
        )
        .withColumn("_processed_at", F.current_timestamp())
    )
    return enriched, quarantine_df, report


def enrich_products(
    df_raw_products: DataFrame,
    config: PipelineConfig,
) -> tuple[DataFrame, DataFrame, DQReport]:
    """Clean, type-cast, validate, and deduplicate raw product records (pure PySpark).

    Deduplicates on `product_id` deterministically so downstream order joins never suffer
    from duplicate-key fan-out (the source Products.csv contains 33 duplicate Product IDs).
    """
    cleaned = (
        df_raw_products.withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("sub_category", F.trim(F.col("sub_category")))
        .withColumn(
            "product_name",
            F.trim(
                F.regexp_replace(
                    F.regexp_replace(F.col("product_name"), "\u00a0", " "),
                    r"\s+",
                    " ",
                )
            ),
        )
        .withColumn("state", F.trim(F.col("state")))
        .withColumn("price_per_product", _safe_cast("price_per_product", "double"))
    )

    valid_df, quarantine_df, report = split_valid_and_quarantine(
        cleaned,
        dataset_name="silver_products",
        dq_config=config.data_quality,
        required_non_null_cols=["product_id", "category", "sub_category"],
        extra_rules={
            "invalid_price_per_product": F.col("price_per_product").isNull()
            | (F.col("price_per_product") < 0)
        },
    )

    dedup_window = Window.partitionBy("product_id").orderBy(
        F.col("price_per_product").desc_nulls_last(),
        F.col("state").asc_nulls_last(),
        F.col("product_name").asc_nulls_last(),
    )
    enriched = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "product_id",
            "category",
            "sub_category",
            "product_name",
            "state",
            "price_per_product",
        )
        .withColumn("_processed_at", F.current_timestamp())
    )
    return enriched, quarantine_df, report


def enrich_orders(
    df_raw_orders: DataFrame,
    df_enriched_customers: DataFrame,
    df_enriched_products: DataFrame,
    config: PipelineConfig,
) -> tuple[DataFrame, DataFrame, DQReport]:
    """Clean orders and build the master enriched orders table using PySpark DataFrame API.

    Includes:
      - Typed order details (order_date, order_year, ship_date, quantity, price, discount)
      - Profit rounded to configured decimal places (default 2)
      - Customer name and country (via broadcast LEFT JOIN to enriched_customers)
      - Product category and sub_category (via broadcast LEFT JOIN to enriched_products)
    """
    decimals = config.transformations.profit_decimal_places
    date_fmt = config.transformations.date_format
    unknown = config.transformations.unknown_placeholder

    typed_orders = (
        df_raw_orders.withColumn("row_id", _safe_cast("row_id", "bigint"))
        .withColumn("order_id", F.trim(F.col("order_id")))
        .withColumn("order_date", _safe_to_date("order_date", date_fmt))
        .withColumn("ship_date", _safe_to_date("ship_date", date_fmt))
        .withColumn("order_year", F.year(F.col("order_date")))
        .withColumn("ship_mode", F.trim(F.col("ship_mode")))
        .withColumn("customer_id", F.trim(F.col("customer_id")))
        .withColumn("product_id", F.trim(F.col("product_id")))
        .withColumn("quantity", _safe_cast("quantity", "int"))
        .withColumn("price", F.round(_safe_cast("price", "double"), decimals))
        .withColumn("discount", _safe_cast("discount", "double"))
        .withColumn("profit", F.round(_safe_cast("profit", "double"), decimals))
    )

    valid_df, quarantine_df, report = split_valid_and_quarantine(
        typed_orders,
        dataset_name="silver_orders",
        dq_config=config.data_quality,
        required_non_null_cols=["row_id", "order_id", "customer_id", "product_id"],
        extra_rules={
            "invalid_order_date": F.col("order_date").isNull(),
            "non_positive_quantity": F.col("quantity").isNull() | (F.col("quantity") <= 0),
            "invalid_profit": F.col("profit").isNull(),
        },
    )

    # Deduplicate on primary key row_id (preserves legitimate multi-line items per order/product)
    order_dedup_win = Window.partitionBy("row_id").orderBy(F.col("order_date").desc_nulls_last())
    dedup_orders = (
        valid_df.withColumn("_rn", F.row_number().over(order_dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    cust_dim = df_enriched_customers.select(
        F.col("customer_id"),
        F.col("customer_name"),
        F.col("country"),
        F.col("segment"),
        F.col("region"),
        F.lit(True).alias("_cust_matched"),
    )
    prod_dim = df_enriched_products.select(
        F.col("product_id"),
        F.col("category"),
        F.col("sub_category"),
        F.col("product_name"),
        F.lit(True).alias("_prod_matched"),
    )

    if config.transformations.broadcast_dimensions:
        cust_dim = F.broadcast(cust_dim)
        prod_dim = F.broadcast(prod_dim)

    enriched = (
        dedup_orders.join(cust_dim, on="customer_id", how="left")
        .join(prod_dim, on="product_id", how="left")
        .withColumn("has_customer_match", F.coalesce(F.col("_cust_matched"), F.lit(False)))
        .withColumn("has_product_match", F.coalesce(F.col("_prod_matched"), F.lit(False)))
        .withColumn("customer_name", F.coalesce(F.col("customer_name"), F.lit(unknown)))
        .withColumn("country", F.coalesce(F.col("country"), F.lit(unknown)))
        .withColumn("category", F.coalesce(F.col("category"), F.lit(unknown)))
        .withColumn("sub_category", F.coalesce(F.col("sub_category"), F.lit(unknown)))
        .withColumn("product_name", F.coalesce(F.col("product_name"), F.lit(unknown)))
        .select(
            "row_id",
            "order_id",
            "order_date",
            "order_year",
            "ship_date",
            "ship_mode",
            "customer_id",
            "customer_name",
            "country",
            "segment",
            "region",
            "product_id",
            "category",
            "sub_category",
            "product_name",
            "quantity",
            "price",
            "discount",
            "profit",
            "has_customer_match",
            "has_product_match",
        )
        .withColumn("_processed_at", F.current_timestamp())
    )
    return enriched, quarantine_df, report


def _persist_quarantine_if_needed(
    spark: SparkSession,
    quarantine_df: DataFrame,
    report: DQReport,
    table_key: str,
    config: PipelineConfig,
) -> None:
    if config.data_quality.quarantine_enabled and report.quarantined_rows > 0:
        q_table = config.full_table_name("bronze", table_key)
        logger.warning("Persisting %d quarantined row(s) to %s", report.quarantined_rows, q_table)
        write_table(spark, quarantine_df, q_table, config)


def run_silver_customers(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read Bronze customers, enrich, quarantine bad rows, and write Silver enriched_customers."""
    ensure_schemas(spark, config)
    df_raw = read_table(spark, config.full_table_name("bronze", "bronze_customers"))
    df_enriched, df_quarantine, report = enrich_customers(df_raw, config)
    _persist_quarantine_if_needed(spark, df_quarantine, report, "quarantine_customers", config)
    write_table(spark, df_enriched, config.full_table_name("silver", "silver_customers"), config)
    return df_enriched


def run_silver_products(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read Bronze products, enrich, quarantine bad rows, and write Silver enriched_products."""
    ensure_schemas(spark, config)
    df_raw = read_table(spark, config.full_table_name("bronze", "bronze_products"))
    df_enriched, df_quarantine, report = enrich_products(df_raw, config)
    _persist_quarantine_if_needed(spark, df_quarantine, report, "quarantine_products", config)
    write_table(spark, df_enriched, config.full_table_name("silver", "silver_products"), config)
    return df_enriched


def run_silver_orders(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read Bronze orders + Silver dimensions, build master enriched_orders, and persist."""
    ensure_schemas(spark, config)
    df_raw_orders = read_table(spark, config.full_table_name("bronze", "bronze_orders"))
    df_customers = read_table(spark, config.full_table_name("silver", "silver_customers"))
    df_products = read_table(spark, config.full_table_name("silver", "silver_products"))

    df_enriched, df_quarantine, report = enrich_orders(
        df_raw_orders, df_customers, df_products, config
    )
    _persist_quarantine_if_needed(spark, df_quarantine, report, "quarantine_orders", config)

    cluster_cols = config.transformations.liquid_clustering.get("silver_orders")
    write_table(
        spark,
        df_enriched,
        config.full_table_name("silver", "silver_orders"),
        config,
        cluster_by=cluster_cols,
    )
    return df_enriched
