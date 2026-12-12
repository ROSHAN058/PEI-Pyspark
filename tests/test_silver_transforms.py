"""Unit tests for Silver cleansing, deduplication, enrichment, and data quality rules."""

from __future__ import annotations

from datetime import date

import pytest
from pyspark.sql import SparkSession

from pei_ecommerce.exceptions import DataQualityError
from pei_ecommerce.transforms.silver import enrich_customers, enrich_orders, enrich_products


def test_enrich_customers_cleans_names_phones_zips_and_deduplicates(
    spark: SparkSession, make_local_config
) -> None:
    config = make_local_config(env="dev", fail_on_error=False)
    rows = [
        # Corrupted digits & symbols, 4-digit US zip, #ERROR! phone, multiline address
        (
            "C-1",
            "Gary567 Hansen@#$",
            "  GARY@Example.COM ",
            "#ERROR!",
            "123 Main St\nBoston, MA 02149",
            "Consumer",
            "United States",
            "Boston",
            "Massachusetts",
            "2149.0",
            "East",
        ),
        # Valid Unicode accented name preserved
        (
            "C-2",
            "  Peter Bühler ",
            "peter@example.com",
            "421.580.0902x9815",
            "45 Oak Ave",
            "Corporate",
            "United States",
            "Chicago",
            "Illinois",
            "60653",
            "Central",
        ),
        # Duplicate C-2 with worse quality (null name & invalid phone) -> should be dropped
        (
            "C-2",
            None,
            "zzz@example.com",
            "-6181",
            "45 Oak Ave",
            "Corporate",
            "United States",
            "Chicago",
            "Illinois",
            "60653",
            "Central",
        ),
        # Blank customer name -> NULL + is_customer_name_missing=True
        (
            "C-3",
            "  12345  ",
            "anon@example.com",
            "-5331",
            "99 Pine Rd",
            "Home Office",
            "United States",
            "Newark",
            "New Jersey",
            "8701",
            "East",
        ),
        # Missing primary key -> quarantined
        (
            None,
            "Bad Row",
            "bad@example.com",
            "555-123-4567",
            "Nowhere",
            "Consumer",
            "United States",
            "Nowhere",
            "NY",
            "10001",
            "East",
        ),
    ]
    cols = [
        "customer_id",
        "customer_name",
        "email",
        "phone",
        "address",
        "segment",
        "country",
        "city",
        "state",
        "postal_code",
        "region",
    ]
    df_raw = spark.createDataFrame(rows, cols)

    df_enriched, df_quarantine, report = enrich_customers(df_raw, config)

    assert report.total_rows == 5
    assert report.quarantined_rows == 1
    assert df_quarantine.count() == 1
    assert df_enriched.count() == 3

    result = {r["customer_id"]: r for r in df_enriched.collect()}
    assert result["C-1"]["customer_name"] == "Gary Hansen"
    assert result["C-1"]["email"] == "gary@example.com"
    assert result["C-1"]["phone"] is None
    assert result["C-1"]["is_valid_phone"] is False
    assert result["C-1"]["postal_code"] == "02149"
    assert result["C-1"]["address"] == "123 Main St, Boston, MA 02149"

    assert result["C-2"]["customer_name"] == "Peter Bühler"
    assert result["C-2"]["phone"] == "421.580.0902x9815"
    assert result["C-2"]["is_valid_phone"] is True

    assert result["C-3"]["customer_name"] is None
    assert result["C-3"]["is_customer_name_missing"] is True
    assert result["C-3"]["phone"] is None
    assert result["C-3"]["postal_code"] == "08701"


def test_enrich_products_deduplicates_and_cleans_nbsp(
    spark: SparkSession, make_local_config
) -> None:
    config = make_local_config(env="dev", fail_on_error=False)
    rows = [
        ("P-1", "Furniture", "Chairs", "Leather\u00a0Task Chair", "New York", "81.882"),
        ("P-1", "Furniture", "Chairs", "Leather Task Chair", "Pennsylvania", "63.686"),
        ("P-2", "Technology", "Phones", "Smart Phone", "Texas", "-10.0"),  # invalid negative price
    ]
    cols = ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"]
    df_raw = spark.createDataFrame(rows, cols)

    df_enriched, df_quarantine, report = enrich_products(df_raw, config)

    assert report.quarantined_rows == 1
    assert df_quarantine.count() == 1
    assert df_enriched.count() == 1

    rec = df_enriched.first()
    assert rec["product_id"] == "P-1"
    assert rec["product_name"] == "Leather Task Chair"
    assert rec["price_per_product"] == pytest.approx(81.882)


def test_enrich_orders_rounds_profit_and_preserves_unmatched_products(
    spark: SparkSession, make_local_config
) -> None:
    config = make_local_config(env="dev", fail_on_error=False)

    df_customers = spark.createDataFrame(
        [("C-1", "Jane Doe", "United States", "Consumer", "West")],
        ["customer_id", "customer_name", "country", "segment", "region"],
    )
    df_products = spark.createDataFrame(
        [("P-1", "Furniture", "Chairs", "Office Chair")],
        ["product_id", "category", "sub_category", "product_name"],
    )
    df_raw_orders = spark.createDataFrame(
        [
            # Normal order with 3-decimal profit -> rounded to 2 decimals
            ("1", "ORD-1", "21/8/2016", "25/8/2016", "Standard Class", "C-1", "P-1", "2", "100.555", "0.1", "63.686"),
            # Second line item for same (ORD-1, P-1) with different row_id -> MUST be preserved
            ("2", "ORD-1", "21/8/2016", "25/8/2016", "Standard Class", "C-1", "P-1", "3", "150.00", "0.0", "-14.924"),
            # Order referencing missing product P-999 -> LEFT JOIN preserves order with 'Unknown'
            ("3", "ORD-2", "5/1/2017", "9/1/2017", "First Class", "C-1", "P-999", "1", "25.0", "0.0", "5.125"),
            # Invalid order (bad date + non-positive quantity) -> quarantined
            ("4", "ORD-3", "not-a-date", "9/1/2017", "First Class", "C-1", "P-1", "0", "10.0", "0.0", "1.0"),
        ],
        [
            "row_id",
            "order_id",
            "order_date",
            "ship_date",
            "ship_mode",
            "customer_id",
            "product_id",
            "quantity",
            "price",
            "discount",
            "profit",
        ],
    )

    df_enriched, df_quarantine, report = enrich_orders(
        df_raw_orders, df_customers, df_products, config
    )

    assert report.quarantined_rows == 1
    assert df_quarantine.count() == 1
    assert df_enriched.count() == 3

    by_row = {r["row_id"]: r for r in df_enriched.collect()}
    assert by_row[1]["order_date"] == date(2016, 8, 21)
    assert by_row[1]["order_year"] == 2016
    assert by_row[1]["profit"] == pytest.approx(63.69)
    assert by_row[1]["customer_name"] == "Jane Doe"
    assert by_row[1]["country"] == "United States"
    assert by_row[1]["category"] == "Furniture"
    assert by_row[1]["sub_category"] == "Chairs"
    assert by_row[1]["has_product_match"] is True

    assert by_row[2]["profit"] == pytest.approx(-14.92)

    assert by_row[3]["order_year"] == 2017
    assert by_row[3]["has_product_match"] is False
    assert by_row[3]["category"] == "Unknown"
    assert by_row[3]["sub_category"] == "Unknown"


def test_fail_on_error_blocks_on_dq_violations(spark: SparkSession, make_local_config) -> None:
    config = make_local_config(env="prod", fail_on_error=True)
    df_bad_products = spark.createDataFrame(
        [("P-1", "Furniture", "Chairs", "Chair", "NY", "-5.0")],
        ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"],
    )
    with pytest.raises(DataQualityError, match="failed data quality validation"):
        enrich_products(df_bad_products, config)
