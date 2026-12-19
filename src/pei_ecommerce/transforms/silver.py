



"""Silver layer: clean, standardise and join the bronze data (pure PySpark)."""

from collections.abc import Mapping, Sequence

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pei_ecommerce.common.exceptions import ConfigError
from pei_ecommerce.common.logging_utils import get_logger
from pei_ecommerce.common.quality import Check, run_checks
from pei_ecommerce.common.spark_utlis import read_table, write_table,replace_placeholder

logger = get_logger(__name__)
DEFAULT_INVALID_PHONE_TOKENS = ("", "#ERROR!", "N/A", "UNKNOWN", "NULL", "NA", "NONE")

DEFAULT_NAME_REPLACEMENTS= {"0":"o","1":"l","5":"s","@":"a","!":"i","         ":"","       ":"","  ":"","[^a-zA-Z ]":""}
def latest_batch(df: DataFrame) -> DataFrame:
    """Bronze re-appends the whole file each run - keep only the newest batch."""
    if "_ingested_at" not in df.columns:
        return df
    row = df.agg(F.max("_ingested_at")).first()
    max_ts = row[0] if row is not None else None
    if max_ts is None:
        return df
    return df.filter(F.col("_ingested_at") == max_ts)


def clean_customer_name(
    customer_name: Column,
    overrides: Mapping[str, str] | None = None,
) -> Column:
    """Clean and normalize customer names, applying overrides for known bad patterns."""
    applied_overrides = DEFAULT_NAME_REPLACEMENTS if overrides is None else dict(overrides)
    cleaned = replace_placeholder(customer_name.cast("string"), applied_overrides)
    return F.when(cleaned == "", F.lit(None).cast("string")).otherwise(cleaned)

    

def clean_phone_number(
    phone: Column,
    invalid_tokens: Sequence[str] = DEFAULT_INVALID_PHONE_TOKENS,
) -> Column:
    """Standardize phone numbers to `(XXX) XXX-XXXX`, nullifying formula errors and junk.

    Drops trailing extensions (`x123`), strips optional `001` / `1` US country prefix,
    and requires exactly 10 core digits.
    """
    raw = F.trim(phone.cast("string"))
    upper_invalid = [tok.upper() for tok in invalid_tokens]
    digits = F.regexp_replace(F.regexp_replace(raw, r"(?i)x\s*\d+\s*$", ""), r"\D", "")
    core = (
        F.when(digits.rlike(r"^001\d{10}$"), F.substring(digits, 4, 10))
        .when(digits.rlike(r"^1\d{10}$"), F.substring(digits, 2, 10))
        .otherwise(digits)
    )
    formatted = F.concat(
        F.lit("("),
        F.substring(core, 1, 3),
        F.lit(") "),
        F.substring(core, 4, 3),
        F.lit("-"),
        F.substring(core, 7, 4),
    )
    return (
        F.when(raw.isNull() | (raw == "") | F.upper(raw).isin(upper_invalid), F.lit(None).cast("string"))
        .when(raw.rlike(r"^-\d+$"), F.lit(None).cast("string"))
        .when(F.length(core) == 10, formatted)
        .otherwise(F.lit(None).cast("string"))
    )


def clean_postal_code(postal_code: Column, country: Column) -> Column:
    """Strip trailing `.0` from numeric Excel postal codes and left-pad 1–4 digit US ZIPs to 5."""
    raw = F.regexp_replace(F.trim(postal_code.cast("string")), r"\.0$", "")
    is_short_us_zip = (F.trim(country.cast("string")) == F.lit("United States")) & raw.rlike(r"^\d{1,4}$")
    return (
        F.when(raw.isNull() | (raw == ""), F.lit(None).cast("string"))
        .when(is_short_us_zip, F.lpad(raw, 5, "0"))
        .otherwise(raw)
    )


def clean_address(address: Column) -> Column:
    """Flatten embedded newlines into `, ` and collapse repeated whitespace."""
    normalized = F.trim(
        F.regexp_replace(
            F.regexp_replace(address.cast("string"), r"[\r\n]+", ", "),
            r"\s+",
            " ",
        )
    )
    return F.when(normalized == "", F.lit(None).cast("string")).otherwise(normalized)


# ---------------------------------------------------------------------------
# 2. Pure DataFrame Transformations (Composable & Unit-Testable)
# ---------------------------------------------------------------------------


def clean_whitespace(col: Column) -> Column:
    """Replace non-breaking spaces and collapse repeated whitespace."""
    normalized = F.trim(F.regexp_replace(F.regexp_replace(col.cast("string"), "\u00a0", " "), r"\s+", " "))
    return F.when(normalized == "", F.lit(None).cast("string")).otherwise(normalized)


_FALLBACK_DATE_FORMATS: tuple[str, ...] = (
    "d/M/yyyy",
    "yyyy-MM-dd",
    "d-M-yyyy",
    "M/d/yyyy",
    "yyyy/MM/dd",
)


def _safe_to_date(col: Column, date_format: str = "d/M/yyyy") -> Column:
    """ANSI-safe multi-format date parsing returning NULL only on unparseable dates."""
    trimmed = F.trim(col.cast("string"))
    parser = F.try_to_date if hasattr(F, "try_to_date") else F.to_date

    formats = [date_format] + [fmt for fmt in _FALLBACK_DATE_FORMATS if fmt != date_format]
    candidates = [parser(trimmed, fmt) for fmt in formats]
    candidates.append(parser(trimmed))
    return F.coalesce(*candidates)


def deduplicate_by_key(
    df: DataFrame,
    key_cols: Sequence[str],
    order_cols: Sequence[Column],
) -> DataFrame:
    """Deterministically keep one row per key, preferring latest `_ingested_at` when present."""
    effective_order: list[Column] = []
    if "_ingested_at" in df.columns:
        effective_order.append(F.col("_ingested_at").desc_nulls_last())
    effective_order.extend(order_cols)

    window_spec = Window.partitionBy(*key_cols).orderBy(*effective_order)
    return (
        df.withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def deduplicate_customers(df: DataFrame) -> DataFrame:
    """Deterministically keep one row per `customer_id`."""
    return deduplicate_by_key(
        df,
        key_cols=["customer_id"],
        order_cols=[
            F.col("customer_name").isNotNull().desc(),
            F.col("phone").isNotNull().desc(),
            F.col("customer_name").asc_nulls_last(),
            F.col("email").asc_nulls_last(),
        ],
    )


def transform_customers(
    df_raw: DataFrame,
    *,
    name_overrides: dict[str, str] | None = None,
    invalid_phone_tokens: Sequence[str] = DEFAULT_INVALID_PHONE_TOKENS,
) -> DataFrame:
    """Clean, standardize, flag, and deduplicate raw Bronze customers into Silver shape."""
    df_raw=latest_batch(df_raw)
    cleaned_name = clean_customer_name(F.col("customer_name"), overrides=name_overrides)
    cleaned_phone = clean_phone_number(F.col("phone"), invalid_tokens=invalid_phone_tokens)
    trimmed_email = F.trim(F.col("email").cast("string"))

    # Single withColumns projection keeps the Catalyst logical plan shallow
    df_cleaned = df_raw.withColumns(
        {
            "customer_id": F.trim(F.col("customer_id").cast("string")),
            "customer_name": cleaned_name,
            "email": F.when(trimmed_email == "", F.lit(None).cast("string")).otherwise(
                F.lower(trimmed_email)
            ),
            "phone": cleaned_phone,
            "address": clean_address(F.col("address")),
            "segment": F.trim(F.col("segment").cast("string")),
            "country": F.trim(F.col("country").cast("string")),
            "city": F.trim(F.col("city").cast("string")),
            "state": F.trim(F.col("state").cast("string")),
            "postal_code": clean_postal_code(F.col("postal_code"), F.col("country")),
            "region": F.trim(F.col("region").cast("string")),
        }
    )

    # Filter out blank/null primary keys before deduplicating
    df_valid = df_cleaned.filter(
        F.col("customer_id").isNotNull() & (F.col("customer_id") != "")
    )

    df_dedup = deduplicate_customers(df_valid)

    return df_dedup.select(
        "customer_id",
        "customer_name",
        "email",
        "phone",
        F.col("phone").isNotNull().alias("is_valid_phone"),
        F.col("customer_name").isNull().alias("is_customer_name_missing"),
        #customer_name_needs_review(F.col("customer_name")).alias("needs_name_review"),
        "address",
        "segment",
        "country",
        "city",
        "state",
        "postal_code",
        "region",
        F.current_timestamp().alias("_processed_at"),
    )





def transform_products(df_raw: DataFrame) -> DataFrame:
    """Clean non-breaking spaces, cast price, and deterministically deduplicate products."""
    df_raw = latest_batch(df_raw)

    df_cleaned = df_raw.withColumns(
        {
            "product_id": F.trim(F.col("product_id").cast("string")),
            "category": F.trim(F.col("category").cast("string")),
            "sub_category": F.trim(F.col("sub_category").cast("string")),
            "product_name": clean_whitespace(F.col("product_name")),
            "state": F.trim(F.col("state").cast("string")),
            "price_per_product": F.col("price_per_product").cast("double"),
        }
    )

    df_valid = df_cleaned.filter(
        F.col("product_id").isNotNull() & (F.col("product_id") != "")
    )

    df_dedup = deduplicate_by_key(
        df_valid,
        key_cols=["product_id"],
        order_cols=[
            F.col("price_per_product").desc_nulls_last(),
            F.col("state").asc_nulls_last(),
            F.col("product_name").asc_nulls_last(),
        ],
    )

    return df_dedup.select(
        "product_id",
        "category",
        "sub_category",
        "product_name",
        "state",
        "price_per_product",
        F.current_timestamp().alias("_processed_at"),
    )


def transform_orders(
    df_raw_orders: DataFrame,
    date_format: str = "d/M/yyyy",
    profit_decimals: int = 2,
) -> DataFrame:
    """Clean order columns, round profit/price, and keep one row per row_id."""
    df_raw_orders = latest_batch(df_raw_orders)

    order_date = _safe_to_date(F.col("order_date"), date_format)
    df_typed = df_raw_orders.withColumns(
        {
            "row_id": F.col("row_id").cast("bigint"),
            "order_id": F.trim(F.col("order_id").cast("string")),
            "order_date": order_date,
            "ship_date": _safe_to_date(F.col("ship_date"), date_format),
            "order_year": F.year(order_date),
            "ship_mode": F.trim(F.col("ship_mode").cast("string")),
            "customer_id": F.trim(F.col("customer_id").cast("string")),
            "product_id": F.trim(F.col("product_id").cast("string")),
            "quantity": F.col("quantity").cast("int"),
            "price": F.round(F.col("price").cast("double"), profit_decimals),
            "discount": F.col("discount").cast("double"),
            "profit": F.round(F.col("profit").cast("double"), profit_decimals),
        }
    )

    df_dedup = deduplicate_by_key(
        df_typed,
        key_cols=["row_id"],
        order_cols=[F.col("order_date").desc_nulls_last()],
    )


    return df_dedup.withColumn("_processed_at", F.current_timestamp())


def build_order_information(
    df_orders: DataFrame,
    df_customers: DataFrame,
    df_products: DataFrame,
    *,
    profit_decimals: int = 2,
    unknown_placeholder: str = "Unknown",
) -> DataFrame:
    """Build enriched Order Information table joining Silver orders, customers, and products.

    Operations:
      - Profit (and price) rounded to `profit_decimals` (default 2) decimal places
      - Enriched with Customer `customer_name` and `country` (broadcast LEFT JOIN)
      - Enriched with Product `category` and `sub_category` (broadcast LEFT JOIN)
    """
    cust_dim = F.broadcast(
        df_customers.select("customer_id", "customer_name", "country")
    )
    prod_dim = F.broadcast(
        df_products.select("product_id", "category", "sub_category")
    )
    unknown = F.lit(unknown_placeholder)

    return (
        df_orders.join(cust_dim, on="customer_id", how="left")
        .join(prod_dim, on="product_id", how="left")
        .select(
            F.col("row_id"),
            F.col("order_id"),
            F.col("order_date"),
            F.col("order_year"),
            F.col("ship_date"),
            F.col("ship_mode"),
            F.col("customer_id"),
            F.coalesce(F.col("customer_name"), unknown).alias("customer_name"),
            F.coalesce(F.col("country"), unknown).alias("country"),
            F.col("product_id"),
            F.coalesce(F.col("category"), unknown).alias("category"),
            F.coalesce(F.col("sub_category"), unknown).alias("sub_category"),
            F.col("quantity"),
            F.round(F.col("price").cast("double"), profit_decimals).alias("price"),
            F.col("discount"),
            F.round(F.col("profit").cast("double"), profit_decimals).alias("profit"),
            F.current_timestamp().alias("_processed_at"),
        )
    )


# ---------------------------------------------------------------------------
# 3. Unified Silver Table Runner (I/O + Write + Single-Pass DQ Validation)
# ---------------------------------------------------------------------------


def run_silver(
    spark: SparkSession,
    source_table: str,
    target_table: str,
    source_name: str,
    write_mode: str = "overwrite",
    customers_table: str | None = None,
    products_table: str | None = None,
    invalid_phone_tokens: Sequence[str] = DEFAULT_INVALID_PHONE_TOKENS,
    name_overrides: Mapping[str, str] | None = None,
    date_format: str = "d/M/yyyy",
    profit_decimals: int = 2,
    unknown_placeholder: str = "Unknown",
    min_rows: int = 1,
) -> DataFrame:
    """Run Silver enrichment for `customers`, `products`, `orders`, or `order_info`."""
    dataset = source_name.lower().strip()
    logger.info("Running Silver transform [%s]: %s -> %s", dataset, source_table, target_table)

    df_raw = read_table(spark, source_table)

    if dataset == "customers":
        df_enriched = transform_customers(
            df_raw,
            name_overrides=name_overrides,
            invalid_phone_tokens=invalid_phone_tokens,
        )
        unique_key = None  # customer_id is unique after dedup; skip the redundant distinct-key grouping pass
        checks = [
            Check("null_customer_id", F.col("customer_id").isNull(), fail=True),
            Check("missing_customer_name", F.col("is_customer_name_missing"), fail=False),
            Check("invalid_phone", ~F.col("is_valid_phone"), fail=False),
        ]
    elif dataset == "products":
        df_enriched = transform_products(df_raw)
        unique_key = ["product_id"]
        checks = [
            Check("null_product_id", F.col("product_id").isNull(), fail=True),
            Check(
                "invalid_price",
                F.col("price_per_product").isNull() | (F.col("price_per_product") < 0),
                fail=False,
            ),
        ]
    elif dataset == "orders":
        
        df_enriched = transform_orders(
            df_raw,
            date_format=date_format,
            profit_decimals=profit_decimals,
        )
        unique_key = ["row_id"]
        checks = [
            Check("null_order_id", F.col("order_id").isNull() | (F.col("order_id") == ""), fail=True),
            Check("null_order_date", F.col("order_date").isNull(), fail=True),
            Check("invalid_quantity", F.col("quantity").isNull() | (F.col("quantity") <= 0), fail=False),
            Check("null_profit", F.col("profit").isNull(), fail=False),
        ]
    elif dataset == "order_info":
        if not customers_table or not products_table:
            raise ConfigError(
                "Silver 'order_info' requires both 'customers_table' and 'products_table'."
            )
        df_enriched = build_order_information(
            df_orders=df_raw,
            df_customers=read_table(spark, customers_table),
            df_products=read_table(spark, products_table),
            profit_decimals=profit_decimals,
            unknown_placeholder=unknown_placeholder,
        )
        unique_key = None  # row_id is unique after dedup; skip the redundant distinct-key grouping pass
        checks = [
            Check("null_order_id", F.col("order_id").isNull() | (F.col("order_id") == ""), fail=True),
            Check("null_order_date", F.col("order_date").isNull(), fail=True),
            Check("unmatched_customers", F.col("country") == F.lit(unknown_placeholder), fail=False),
            Check("unmatched_products", F.col("category") == F.lit(unknown_placeholder), fail=False),
        ]
    else:
        raise ConfigError(
            f"Unsupported Silver source_name '{source_name}'. "
            "Expected one of: ['customers', 'order_info', 'orders', 'products']."
        )

    # Save the cleaned data, then double-check the saved table itself.
    write_table(df_enriched, target_table, mode=write_mode)

    # One aggregation pass counts rows and every rule violation at once.
    df_written = read_table(spark, target_table)
    run_checks(
        df_written,
        dataset=target_table,
        unique_key=unique_key,
        min_rows=min_rows,
        checks=checks,
    )
    logger.info("Completed Silver transform [%s] -> %s", dataset, target_table)
    return df_written
