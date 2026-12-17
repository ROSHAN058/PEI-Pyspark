from pyspark.sql import functions as F

def latest_batch(df):
    """Bronze re-appends the whole file each run - keep only the newest batch."""
    return df.filter(F.col("_ingested_at") == df.agg(F.max("_ingested_at")).first()[0])

# ---------- ORDERS ----------
orders = (latest_batch(spark.read.table("pei_dev.bronze.raw_orders"))
    .dropDuplicates(["row_id"])
    .filter(F.col("order_id").isNotNull() & (F.trim("order_id") != ""))
    .withColumn("order_date", F.to_date("order_date", "d/M/yyyy"))
    .withColumn("ship_date",  F.to_date("ship_date",  "d/M/yyyy"))
    .withColumn("quantity",   F.col("quantity").cast("int"))
    .withColumn("price",      F.col("price").cast("double"))
    .withColumn("discount",   F.col("discount").cast("double"))
    .withColumn("profit",     F.col("profit").cast("double"))
    .filter(F.col("order_date").isNotNull() & F.col("ship_date").isNotNull()
            & (F.col("ship_date") >= F.col("order_date")))
    .withColumn("_processed_at", F.current_timestamp()))

# ---------- CUSTOMERS (incl. phone cleaning) ----------
digits = F.regexp_replace(F.regexp_replace(F.coalesce(F.col("phone"), F.lit("")), r"x.*$", ""), r"[^0-9]", "")
normalized = (F
    .when(F.col("phone").isNull() | F.trim(F.col("phone")).isin("", "#ERROR!"), F.lit(None).cast("string"))
    .when((F.length(digits) == 13) & digits.startswith("001"), F.substring(digits, 4, 10))
    .when(F.length(digits) == 10, digits)
    .otherwise(F.lit(None).cast("string")))

customers = (latest_batch(spark.read.table("pei_dev.bronze.raw_customers"))
    .dropDuplicates(["customer_id"])
    .filter(F.col("customer_id").isNotNull() & (F.trim("customer_id") != ""))
    .withColumn("customer_name", F.trim("customer_name"))
    .withColumn("email", F.lower(F.trim("email")))
    .withColumn("segment", F.trim("segment"))
    .withColumn("phone_ext", F.regexp_extract(F.coalesce(F.col("phone"), F.lit("")), r"x\s*([0-9]+)", 1))
    .withColumn("phone_ext", F.when(F.col("phone_ext") != "", F.col("phone_ext")).otherwise(F.lit(None).cast("string")))
    .withColumn("phone_clean", F.when(normalized.isNotNull(),
        F.concat(F.lit("("), F.substring(normalized, 1, 3), F.lit(") "),
                 F.substring(normalized, 4, 3), F.lit("-"), F.substring(normalized, 7, 4))))
    .withColumn("phone_valid", normalized.isNotNull())
    .withColumn("_processed_at", F.current_timestamp()))

# ---------- PRODUCTS ----------
products = (latest_batch(spark.read.table("pei_dev.bronze.raw_products"))
    .dropDuplicates(["product_id", "product_name", "state"])
    .filter(F.col("product_id").isNotNull() & (F.trim("product_id") != ""))
    .withColumn("price_per_product", F.col("price_per_product").cast("double"))
    .withColumn("_processed_at", F.current_timestamp()))

for name, df in [("clean_orders", orders), ("clean_customers", customers), ("clean_products", products)]:
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true")
       .saveAsTable(f"pei_dev.silver.{name}"))
    print(name, "->", df.count(), "rows")