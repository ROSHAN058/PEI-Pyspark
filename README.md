# PEI E-commerce Sales Data Processing (PySpark + JSON Config + Databricks Asset Bundles)

A production-ready, **JSON config-driven**, **Python wheel (`.whl`)**, and **Databricks Asset Bundle (DABs)** medallion pipeline (`dev`, `qa`, `prod`) built with pure PySpark transformations, Delta Lake Change Data Feed (CDF), single-pass Data Quality gates, and parameterized SQL analytics.

---

## Architecture & Workflow DAG

The Databricks Lakeflow Job (`resources/pei_ecommerce_etl.job.yml`) runs **3 parallel Bronze -> Silver lanes** before fanning into `order_information`, Gold `agg_profit`, and the 4 SQL profit analytics reports:

```mermaid
flowchart LR
    subgraph Sources["Raw Landing (UC Volume)"]
        C["Customer.xlsx (793)"]
        O["Orders.json (9,994)"]
        P["Products.csv (1,851)"]
    end

    subgraph Bronze["Bronze Layer (CDF Enabled)"]
        BC["raw_customers"]
        BO["raw_orders"]
        BP["raw_products"]
    end

    subgraph Silver["Silver Layer (PySpark + Single-Pass DQ)"]
        SC["enriched_customers (793)"]
        SO["enriched_orders (9,994)"]
        SP["enriched_products (1,818)"]
        OI["order_information (9,994)"]
    end

    subgraph Gold["Gold Layer"]
        GA["agg_profit (8,129)"]
        R1["gold_profit_by_year"]
        R2["gold_profit_by_year_category"]
        R3["gold_profit_by_customer"]
        R4["gold_profit_by_customer_year"]
    end

    C --> BC --> SC --> OI
    O --> BO --> SO --> OI
    P --> BP --> SP --> OI
    OI --> GA
    GA --> R1
    GA --> R2
    GA --> R3
    GA --> R4
```

---

## Medallion Layers

### 1. Bronze Layer (`transforms/bronze.py` / `jobs/bronze_job.py` / `pei-bronze`)
- Driven by `file_sources` in `src/pei_ecommerce/config/pei_config.json` (explicit `schema`, format `options`, and `column_mapping`).
- Supports `Orders.json` (multiline JSON), `Customer.xlsx` (Databricks native Excel `headerRows: "1"` + local fallback normalization), and `Products.csv` (escaped/quoted multiline CSV).
- Attaches audit metadata (`_source_file`, `_env`, `_ingested_at`) and writes Delta tables with **Change Data Feed (`delta.enableChangeDataFeed = true`)** enabled (`raw_customers`, `raw_orders`, `raw_products`).

### 2. Silver Layer (`transforms/silver.py` / `jobs/silver_job.py` / `pei-silver`)
Unified runner `run_silver(...)` dispatches dynamically by `--source_name` (`customers`, `products`, `orders`, `order_info`):
- **`enriched_customers` (`transform_customers`)**: Filters to `latest_batch`, cleans noisy customer names via placeholder replacements, standardizes phones to `(XXX) XXX-XXXX` (nullifying `#ERROR!` and negative Excel artifacts), normalizes US 5-digit ZIP codes, flattens address newlines, drops blank IDs, and deterministically deduplicates on `customer_id`.
- **`enriched_products` (`transform_products`)**: Strips non-breaking spaces (`\u00a0`), casts `price_per_product` to `double`, and deduplicates `product_id` (33 duplicate product IDs resolved deterministically to prevent join fan-out).
- **`enriched_orders` (`transform_orders`)**: ANSI-safe multi-format date parsing (`d/M/yyyy`, `yyyy-MM-dd`, `d-M-yyyy`, `M/d/yyyy`, `yyyy/MM/dd`), extracts `order_year`, rounds `price` and `profit` to 2 decimal places, and deduplicates on `row_id`.
- **`order_information` (`build_order_information`)**: Broadcast `LEFT JOIN`s `enriched_orders` with `enriched_customers` (`customer_name`, `country`) and `enriched_products` (`category`, `sub_category`), rounds `profit` to 2 decimal places, and fills unmatched dimension attributes with `"Unknown"` so no orders or profit are dropped.
- Every Silver table is validated via single-pass `run_checks(...)` (`common/quality.py`).

### 3. Gold Aggregation Layer (`transforms/gold.py` / `jobs/gold_job.py` / `pei-gold`)
- Reads `silver.order_information` and computes `gold.agg_profit` (`build_agg_profit`) grouped by `transformations.gold_agg_profit`:
  `["order_year", "category", "sub_category", "customer_id", "customer_name"]`.
- Produces `total_profit`, `avg_profit`, `min_profit`, `max_profit`, `total_revenue` (all rounded to `profit_decimal_places`), `total_quantity`, `order_line_count`, `distinct_order_count`, and `_processed_at`.
- Enforces DQ checks on uniqueness, non-empty row count, `null_order_year`, and `null_total_profit`.

### 4. SQL Profit Report Analytics (`transforms/sql_reports.py` / `jobs/sql_analytics_job.py` / `pei-sql-analytics`)
- Reads parameterized SQL templates from `sql_queries` in `src/pei_ecommerce/config/pei_config.json`, substituting `{agg_table}` and `{profit_decimals}` at runtime.
- Executes, persists, and validates all 4 Gold reporting tables:
  1. `gold_profit_by_year` — Profit, order line count, and quantity by `order_year`
  2. `gold_profit_by_year_category` — Profit by `order_year` and `category`
  3. `gold_profit_by_customer` — Profit by `customer_id` and `customer_name` (descending by profit)
  4. `gold_profit_by_customer_year` — Profit by `customer_id`, `customer_name`, and `order_year`

---

## Project Structure

```text
PEI-Pyspark/
├── .github/workflows/
│   └── ci-cd.yml                            # GitHub Actions: PySpark unit tests + DABs deploy (dev/qa/prod)
├── databricks.yml                           # DABs bundle config (uv wheel build + dev/qa/prod targets)
├── pyproject.toml                           # Hatchling wheel build & CLI entry points
├── resources/
│   └── pei_ecommerce_etl.job.yml            # 9-task Serverless Lakeflow ETL Job DAG
├── src/pei_ecommerce/
│   ├── config/
│   │   └── pei_config.json                  # Unified JSON config (catalogs, schemas, file_sources, tables, DQ, sql_queries)
│   ├── common/
│   │   ├── TaskParmsParser.py               # Dynamic CLI parser (--key=value and --key value)
│   │   ├── exceptions.py                    # PipelineError, ConfigError, IngestionError, DataQualityError, TransformationError
│   │   ├── logging_utils.py                 # Structured pipeline logger
│   │   ├── quality.py                       # Single-pass Check & run_checks DQ framework
│   │   ├── spark_utlis.py                   # StructType builder, readers, Delta/CDF writers, column mapping, metadata
│   │   └── utils.py                         # Bundled JSON config loader, SparkSession factory (Databricks Connect / local)
│   ├── transforms/
│   │   ├── bronze.py                        # Bronze ingestion (`ingest_raw_dataset`)
│   │   ├── silver.py                        # Silver transforms & unified `run_silver`
│   │   ├── gold.py                          # Gold aggregation (`build_agg_profit`, `run_gold_aggregation`)
│   │   └── sql_reports.py                   # Config-driven SQL report runner (`run_sql_analytics`)
│   └── jobs/
│       ├── base_job.py                      # Shared `CommonParmsParser` base class for all jobs
│       ├── bronze_job.py                    # Entry point: `pei-bronze`
│       ├── silver_job.py                    # Entry point: `pei-silver`
│       ├── gold_job.py                      # Entry point: `pei-gold`
│       ├── sql_analytics_job.py             # Entry point: `pei-sql-analytics`
│       └── PEI_assesment.py                 # Interactive notebook / local verification runner
└── tests/
    ├── spark_test_base.py                   # Shared local PySpark `SparkTestCase`
    ├── test_bronze.py                       # Bronze column mapping, metadata & ingestion tests
    ├── test_silver.py                       # Silver customer/product/order cleaning, dedup & order_information tests
    ├── test_gold.py                         # Gold aggregation & DQ pass/fail tests
    └── test_sql_analytics.py                # All 4 SQL reports, parameter substitution & ConfigError tests
```

---

## Local Development & Unit Testing

### 1. Build the Python Wheel (`.whl`)
```bash
uv build --wheel
# Output: dist/pei_ecommerce-1.0.0-py3-none-any.whl
```

### 2. Run Unit Tests (Bronze, Silver, Gold, SQL Analytics)
Create an isolated local PySpark virtualenv (separate from `databricks-connect`) and run all 14 unit tests:
```bash
uv venv .venv-local --python 3.12
uv pip install --python .venv-local/bin/python pyspark openpyxl
uv pip install --python .venv-local/bin/python --no-deps -e .

PYTHONPATH=src:. .venv-local/bin/python -m unittest discover -s tests -p "test_*.py" -v
```

### 3. Job CLI Arguments
All job entry points inherit `CommonParmsParser` and accept `--env`, `--layer`, and `--source_name`:
```bash
# Bronze
pei-bronze --env=dev --layer=bronze --source_name=customers
pei-bronze --env=dev --layer=bronze --source_name=orders
pei-bronze --env=dev --layer=bronze --source_name=products

# Silver
pei-silver --env=dev --layer=silver --source_name=customers
pei-silver --env=dev --layer=silver --source_name=orders
pei-silver --env=dev --layer=silver --source_name=products
pei-silver --env=dev --layer=silver --source_name=order_info

# Gold Aggregation & SQL Analytics
pei-gold --env=dev --layer=gold --source_name=agg_profit
pei-sql-analytics --env=dev --layer=gold --source_name=profit_analytics
```

---

## Databricks Asset Bundle Deployment (`dev` / `qa` / `prod`)

### Manual CLI Deployment
```bash
# Validate & deploy for a target environment (dev, qa, or prod)
databricks bundle validate -t dev
databricks bundle deploy -t dev

# Run the deployed Lakeflow ETL job
databricks bundle run pei_ecommerce_etl_job -t dev
```

### GitHub Actions CI/CD (`.github/workflows/ci-cd.yml`)
- **On `pull_request` / `push` to `main`**: Runs all PySpark unit tests and verifies `uv build --wheel`.
- **On `push` to `main` or manual `workflow_dispatch`**: Validates and deploys the Databricks Asset Bundle to the selected target (`dev`, `qa`, or `prod`), with an optional checkbox to trigger `pei_ecommerce_etl_job`.
- **Required GitHub Secrets**: `DATABRICKS_HOST` and `DATABRICKS_TOKEN` (configured at the Repository or Environment level).
