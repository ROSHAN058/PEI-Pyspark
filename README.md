# PEI E-commerce Sales Data Processing (PySpark + JSON Config + Databricks Asset Bundles)

A production-ready, **JSON config-driven**, **Python wheel (`.whl`)**, and **Databricks Asset Bundle (DABs)** medallion pipeline (`dev`, `qa`, `prod`) solving the **Lead Data Engineer Task** defined in [Question.text](Question.text).

---

## Problem Statement & Requirement Mapping (`Question.text`)

**Scenario:** Build a scalable, reliable Databricks + PySpark data processing pipeline for an e-commerce platform using `Orders.json`, `Customer.xlsx`, and `Products.csv` ([Source Datasets](https://drive.google.com/drive/folders/1eWxfGcFwJJKAK0Nj4zZeCVx6gagPEEVc?usp=sharing)).

| # | Requirement (`Question.text`) | Engine | Implementation | Output Table(s) | Unit Tests |
| :-: | --- | --- | --- | --- | --- |
| **1** | Create raw tables for each source dataset | Pure PySpark | `transforms/bronze.py` (`pei-bronze`) | `bronze.raw_customers`, `bronze.raw_orders`, `bronze.raw_products` | `tests/test_bronze.py` |
| **2** | Create enriched tables for customers and products | Pure PySpark | `transforms/silver.py` (`pei-silver`) | `silver.enriched_customers`, `silver.enriched_products` | `tests/test_silver.py` |
| **3** | Create enriched order information table (profit rounded to 2 decimals, customer name & country, product category & sub-category) | Pure PySpark | `transforms/silver.py` (`build_order_information`) | `silver.order_information` | `tests/test_silver.py` |
| **4** | Create aggregate table showing profit by Year, Product Category, Product Sub-Category, and Customer | Pure PySpark | `transforms/gold.py` (`pei-gold`) | `gold.agg_profit` | `tests/test_gold.py` |
| **5** | Using SQL, output: Profit by Year, Profit by Year + Category, Profit by Customer, Profit by Customer + Year | Spark SQL | `transforms/sql_reports.py` (`pei-sql-analytics`) + `pei_config.json` | `gold_profit_by_year`, `gold_profit_by_year_category`, `gold_profit_by_customer`, `gold_profit_by_customer_year` | `tests/test_sql_analytics.py` |
| **6** | Data quality, error handling, performance, and unit testing | PySpark + `unittest` | `common/quality.py`, `common/exceptions.py`, broadcast joins, Delta CDF | Single-pass DQ gates + 14 unit tests | `tests/test_*.py` |

---

## Architecture & Workflow DAG

The Databricks Lakeflow Job (`resources/pei_ecommerce_etl.job.yml`) runs **3 parallel Bronze -> Silver lanes** before fanning into `order_information`, Gold `agg_profit`, and the 4 SQL profit analytics reports:

```mermaid
flowchart LR
    subgraph Sources["Raw Landing (UC Volume)"]
        direction TB
        C(["Customer.xlsx — 793 rows"]):::source
        O(["Orders.json — 9,994 rows"]):::source
        P(["Products.csv — 1,851 rows"]):::source
    end

    subgraph Bronze["Bronze Layer (Delta + CDF)"]
        direction TB
        BC[("raw_customers")]:::bronze
        BO[("raw_orders")]:::bronze
        BP[("raw_products")]:::bronze
    end

    subgraph Silver["Silver Layer (PySpark + Single-Pass DQ)"]
        direction TB
        SC[("enriched_customers — 793")]:::silver
        SO[("enriched_orders — 9,994")]:::silver
        SP[("enriched_products — 1,818")]:::silver
        OI[("order_information — 9,994")]:::silverJoin
    end

    subgraph Gold["Gold Layer (Pure PySpark)"]
        direction TB
        GA[("agg_profit — 8,129")]:::gold
    end

    subgraph Reports["SQL Profit Analytics"]
        direction TB
        R1["gold_profit_by_year"]:::report
        R2["gold_profit_by_year_category"]:::report
        R3["gold_profit_by_customer"]:::report
        R4["gold_profit_by_customer_year"]:::report
    end

    C --> BC --> SC
    O --> BO --> SO
    P --> BP --> SP

    SC -->|"Broadcast JOIN"| OI
    SO --> OI
    SP -->|"Broadcast JOIN"| OI

    OI -->|"GroupBy + Round(2)"| GA

    GA -->|"SQL"| R1
    GA -->|"SQL"| R2
    GA -->|"SQL"| R3
    GA -->|"SQL"| R4

    classDef source fill:#EEF2FF,stroke:#6366F1,stroke-width:2px,color:#1E1B4B
    classDef bronze fill:#FEF3C7,stroke:#D97706,stroke-width:2px,color:#78350F
    classDef silver fill:#E0F2FE,stroke:#0284C7,stroke-width:2px,color:#0C4A6E
    classDef silverJoin fill:#CFFAFE,stroke:#0891B2,stroke-width:2.5px,color:#164E63
    classDef gold fill:#FEF08A,stroke:#CA8A04,stroke-width:2.5px,color:#713F12
    classDef report fill:#DCFCE7,stroke:#16A34A,stroke-width:2px,color:#14532D

    style Sources fill:#F8FAFC,stroke:#94A3B8,stroke-dasharray: 5 5,color:#334155
    style Bronze fill:#FFFBEB,stroke:#F59E0B,color:#92400E
    style Silver fill:#F0F9FF,stroke:#38BDF8,color:#075985
    style Gold fill:#FEFCE8,stroke:#EAB308,color:#854D0E
    style Reports fill:#F0FDF4,stroke:#22C55E,color:#166534
```

---

## Medallion Layers

### 1. Bronze Layer (`transforms/bronze.py` / `jobs/bronze_job.py` / `pei-bronze`)
- Driven by `file_sources` in `src/pei_ecommerce/config/pei_config.json` (explicit `schema`, format `options`, and `column_mapping`).
- Supports `Orders.json` (multiline JSON), `Customer.xlsx` (Databricks native Excel `headerRows: "1"` + local fallback normalization), and `Products.csv` (escaped/quoted multiline CSV).
- Attaches audit metadata (`_source_file`, `_env`, `_ingested_at`) and writes Delta tables with **Change Data Feed (`delta.enableChangeDataFeed = true`)** enabled (`raw_customers`, `raw_orders`, `raw_products`).

### 2. Silver Layer (`transforms/silver.py` / `jobs/silver_job.py` / `pei-silver`)
Unified runner `run_silver(...)` dispatches dynamically by `--source_name` (`customers`, `products`, `orders`, `order_info`), writes Delta tables (`overwrite` + `overwriteSchema=true`), and validates every table in a **single Spark aggregation pass** (`common/quality.py`):

#### Detailed Transformation Logic by Table
- **`enriched_customers` (`transform_customers`)**:
  - Filters to `latest_batch` (`_ingested_at == MAX(_ingested_at)`) so re-appended Bronze runs never duplicate history.
  - Cleans `customer_name`, `phone`, `postal_code`, `address`, and lowercases `email` inside a single `withColumns(...)` projection (keeping Catalyst's logical plan shallow).
  - Filters out null/blank `customer_id`, deduplicates deterministically via `Window.partitionBy("customer_id")` (preferring latest `_ingested_at`, non-null `customer_name`, non-null `phone`), and attaches observability flags (`is_valid_phone`, `is_customer_name_missing`, `_processed_at`).
- **`enriched_products` (`transform_products`)**:
  - Filters to `latest_batch`, trims strings, replaces non-breaking spaces (`\u00a0`) and repeated whitespace in `product_name`, casts `price_per_product` to `double`, drops blank `product_id`, and deterministically deduplicates on `product_id` (ordered by `price_per_product DESC`, `state ASC`, `product_name ASC`) — resolving 33 duplicate product IDs before joining to prevent row fan-out.
- **`enriched_orders` (`transform_orders`)**:
  - Filters to `latest_batch`, parses `order_date` and `ship_date` using ANSI-safe `_safe_to_date` (`F.try_to_date` + `F.coalesce` across `d/M/yyyy`, `yyyy-MM-dd`, `d-M-yyyy`, `M/d/yyyy`, `yyyy/MM/dd`), extracts `order_year`, casts numeric types, rounds `price` and `profit` to `profit_decimal_places` (2), and deduplicates on `row_id`.
- **`order_information` (`build_order_information`)**:
  - Performs **broadcast `LEFT JOIN`s** of `enriched_orders` with `enriched_customers` (`customer_name`, `country`) and `enriched_products` (`category`, `sub_category`).
  - Uses `F.coalesce(..., F.lit("Unknown"))` for unmatched dimension keys so zero orders or profit dollars are dropped, and enforces 2-decimal rounding on `price` and `profit`.

#### Regex & Cleansing Reference (`transforms/silver.py`)

| Helper Function | Regex / Pattern | Purpose | Example (`Input` -> `Output`) |
| --- | --- | --- | --- |
| `clean_customer_name` | `"0"`, `"1"`, `"5"`, `"@"`, `"!"` -> `"o"`, `"l"`, `"s"`, `"a"`, `"i"` | Fixes OCR / leetspeak substitutions | `"Al!ce @mith"` -> `"Alice amith"` |
| `clean_customer_name` | `[^a-zA-Z ]` -> `""` | Strips any non-ASCII-letter / non-space characters | `"John#123"` -> `"John"` |
| `clean_phone_number` | `(?i)x\s*\d+\s*$` -> `""` | Strips case-insensitive trailing phone extensions | `"212-555-1234 x99"` -> `"212-555-1234 "` |
| `clean_phone_number` | `\D` -> `""` | Removes all non-digit characters | `"(212) 555-1234"` -> `"2125551234"` |
| `clean_phone_number` | `^001\d{10}$` / `^1\d{10}$` | Strips US country prefix (`001` or `1`) to isolate 10 core digits -> `(XXX) XXX-XXXX` | `"001-212-555-1234"` -> `"(212) 555-1234"` |
| `clean_phone_number` | `^-\d+$` + invalid tokens (`#ERROR!`, `N/A`, `NULL`, ...) | Rejects negative Excel formula outputs and junk tokens | `"-6181"` / `"#ERROR!"` -> `NULL` |
| `clean_postal_code` | `\.0$` -> `""` | Strips trailing `.0` from numeric Excel postal codes | `"1234.0"` -> `"1234"` |
| `clean_postal_code` | `^\d{1,4}$` (when `country == "United States"`) | Left-pads truncated 1–4 digit US ZIP codes to 5 digits (`F.lpad`) | `"1234"` -> `"01234"` |
| `clean_address` | `[\r\n]+` -> `", "` and `\s+` -> `" "` | Flattens embedded newlines and collapses repeated whitespace | `"123 Main\nApt 4"` -> `"123 Main, Apt 4"` |
| `clean_whitespace` | `\u00a0` -> `" "` and `\s+` -> `" "` | Replaces non-breaking spaces and collapses repeated spaces in product names | `"Ergo\u00a0  Chair"` -> `"Ergo Chair"` |

#### Single-Pass Data Quality Gates (`run_checks`)
- **Hard contracts (`fail=True` -> raises `DataQualityError`):** non-empty row count (`min_rows`), key uniqueness (`product_id`, `row_id`), `null_customer_id`, `null_product_id`, `null_order_id`, `null_order_date`.
- **Observability warnings (`fail=False` -> logged):** `missing_customer_name`, `invalid_phone`, `invalid_price`, `invalid_quantity`, `null_profit`, `unmatched_customers`, `unmatched_products`.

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
├── Question.text                            # Lead Data Engineer problem statement & requirements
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
