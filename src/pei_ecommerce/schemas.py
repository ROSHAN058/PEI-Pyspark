"""Explicit PySpark StructType schemas for Bronze raw ingestion.

Bronze tables preserve raw source values faithfully (using StringType for
fragile fields such as dates, postal codes, phones, and potentially quoted
numeric fields) so malformed records are never silently dropped at ingestion
and can be audited or quarantined in Silver.
"""

from pyspark.sql.types import StringType, StructField, StructType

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
