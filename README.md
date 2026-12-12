# PEI E-commerce Sales Data Processing (PySpark + JSON Config + Databricks Asset Bundles)

A production-ready, **JSON config-driven**, **Python wheel (`.whl`)**, and **Databricks Asset Bundle (DABs)** medallion pipeline (`dev`, `qa`, `prod`) solving the PEI Lead Data Engineer E-commerce Sales Data Processing task.

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["Raw Landing (UC Volume)"]
        O["Orders.json (9,994)"]
        C["Customer.xlsx (793)"]
        P["Products.csv (1,851)"]
    end

    subgraph Bronze["Bronze Layer (PySpark)"]
        BO["raw_orders"]
        BC["raw_customers"]
        BP["raw_products"]
    end

    subgraph Silver["Silver Layer (PySpark + DQ)"]
        SC["enriched_customers (793)"]
        SP["enriched_products (1,818 dedup)"]
        SO["enriched_orders (9,994)"]
        Q["quarantine_* tables"]
    end

    subgraph Gold["Gold Layer"]
        GA["agg_profit (PySpark)"]
        SQL1["rpt_profit_by_year (SQL)"]
        SQL2["rpt_profit_by_year_category (SQL)"]
        SQL3["rpt_profit_by_customer (SQL)"]
        SQL4["rpt_profit_by_customer_year (SQL)"]
    end

    O --> BO
    C --> BC
    P --> BP
    BC --> SC
    BP --> SP
    BO --> SO
    SC --> SO
    SP --> SO
    SC -.-> Q
    SP -.-> Q
    SO -.-> Q
    SO --> GA
    GA --> SQL1
    GA --> SQL2
    GA --> SQL3
    GA --> SQL4
```

### Key Production Design Decisions

1. **Pure PySpark for Transformations; SQL for Final Analytics**:
   - All Bronze, Silver, and Gold (`agg_profit`) transformations use the **PySpark DataFrame API** (zero Spark SQL for ETL, zero RDDs/`sparkContext`).
   - All four required business aggregates (*Profit by Year*, *Profit by Year + Category*, *Profit by Customer*, *Profit by Customer + Year*) are produced using **SQL** over `gold.agg_profit` (both via `pei-sql-analytics` and standalone [sql/profit_analytics.sql](sql/profit_analytics.sql)).
2. **Serverless-Ready & No Third-Party Spark-Excel JAR**:
   - Reads `Customer.xlsx` using `openpyxl` (with a zero-dependency stdlib XML fallback) directly from Unity Catalog `/Volumes/...` paths—eliminating the `com.crealytics:spark-excel` Maven JAR blocker on **Databricks Serverless**.
   - Avoids `.cache()`, `.persist()`, RDDs, DBFS mounts, and classic cluster config blocks.
   - Uses Databricks Serverless `performance_target: STANDARD` (cost-optimized for scheduled batch ETL) and job-level `environments` (`environment_version: "4"`).
3. **JSON Config-Driven Across Environments (`dev`, `qa`, `prod`)**:
   - Shared defaults live in [config/base.json](config/base.json), deep-merged with environment overrides in [config/dev.json](config/dev.json), [config/qa.json](config/qa.json), and [config/prod.json](config/prod.json).
   - Configs are both **bundled inside the wheel** (`pei_ecommerce/configs/`) and **synced into the Databricks Workspace** (`${workspace.file_path}/config/${var.env}.json`), allowing runtime tuning without rebuilding code.
   - Strict schema validation (`load_config`) catches missing fields, invalid environments, or bad numeric/format settings before any Spark job runs.
4. **Data Quality Issues Profiled & Handled in Source Data**:
   - **Duplicate `Product ID` fan-out bug (33 duplicates in `Products.csv`)**: Deterministically deduplicated on `product_id` via `Window.partitionBy("product_id")` before joining to `Orders`, preventing row multiplication and profit inflation.
   - **Missing product references (44 `Product ID`s in `Orders.json` absent in `Products.csv`)**: Enriched using **broadcast `LEFT JOIN`** with `has_product_match` observability flag and configurable `Unknown` placeholder so zero orders or profit dollars are silently dropped.
   - **Corrupted `Customer Name` values (76 noisy + 8 null names in `Customer.xlsx`)**: Cleaned with Unicode-aware regex (`[^\p{L}\s'\-]`) so accented names (`Peter Bühler`, `Neil Französisch`) are preserved intact while digits, punctuation, and excess whitespace are removed.
   - **Corrupted `phone` values (135 `#ERROR!` and negative Excel formula outputs like `-6181`)**: Nullified cleanly with an `is_valid_phone` flag.
   - **Truncated US `Postal Code` leading zeros (32 4-digit ZIPs like `2149`)**: Restored to 5-digit strings (`02149`).
   - **Legitimate multi-line items sharing `(Order ID, Product ID)` (8 pairs)**: Deduplicated on primary key `row_id` so valid line items are never dropped.
   - **Quarantine & Configurable DQ Gates**: Invalid records are routed with `dq_failure_reason` to quarantine tables; `fail_on_error` is `false` in `dev` and `true` in `qa`/`prod`.
5. **Performance & Scalability**:
   - Explicit `StructType` Bronze schemas (no expensive `inferSchema` scans).
   - Broadcast joins (`F.broadcast`) for small dimension tables (`customers`, `products`).
   - Delta Lake **Liquid Clustering** (`CLUSTER BY`) on `silver.enriched_orders` (`order_year`, `category`) and `gold.agg_profit` (`order_year`, `category`, `customer_id`).
   - Parallel Silver dimension tasks (`transform_silver_customers` and `transform_silver_products`) in the Databricks Workflow DAG.

---

## Project Structure

```text
PEI-Pyspark/
├── databricks.yml                           # DABs bundle config (wheel artifact + dev/qa/prod targets)
├── pyproject.toml                           # Hatchling Python wheel build & CLI entry points
├── config/
│   ├── base.json                            # Shared schema mappings, table names, DQ & transform rules
│   ├── dev.json                             # dev overrides (pei_dev, fail_on_error=false)
│   ├── qa.json                              # qa overrides  (pei_qa,  fail_on_error=true)
│   └── prod.json                            # prod overrides (pei_prod, fail_on_error=true)
├── resources/
│   ├── pei_ecommerce_etl.job.yml            # Serverless multi-task python_wheel_task Lakeflow Job
│   └── pei_unity_catalog.schema.yml         # Unity Catalog schemas (bronze/silver/gold) & Volumes
├── sql/
│   └── profit_analytics.sql                 # Parameterized Databricks SQL file for all 4 SQL aggregates
├── src/pei_ecommerce/
│   ├── config.py                            # Typed JSON config loader, deep-merger & validator
│   ├── exceptions.py                        # Custom exception hierarchy
│   ├── io.py                                # Serverless-safe JSON/CSV/XLSX readers & Delta writers
│   ├── logging_utils.py                     # Structured logging
│   ├── quality.py                           # Row-level DQ validation & quarantine router
│   ├── schemas.py                           # Explicit Bronze StructType schemas
│   ├── transforms/
│   │   ├── bronze.py                        # Task 1: Raw Bronze table ingestion
│   │   ├── silver.py                        # Tasks 2 & 3: Enriched customers, products, master orders
│   │   └── gold.py                          # Task 4: Gold agg_profit table (PySpark)
│   ├── analytics/
│   │   └── sql_reports.py                   # Task 5: 4 required SQL profit aggregates
│   └── jobs/
│       ├── cli.py                           # Shared CLI flags (--env, --config-path, --catalog, ...)
│       ├── bronze_job.py                    # Entry point: pei-bronze
│       ├── silver_job.py                    # Entry point: pei-silver
│       ├── gold_job.py                      # Entry point: pei-gold
│       ├── sql_analytics_job.py             # Entry point: pei-sql-analytics
│       └── pipeline_job.py                  # Entry point: pei-pipeline (full E2E runner)
└── tests/
    ├── conftest.py                          # Local SparkSession & isolated Parquet config fixtures
    ├── test_config.py                       # Env JSON config, CLI overrides & DABs YAML tests
    ├── test_bronze.py                       # Bronze ingestion & error-handling tests
    ├── test_silver_transforms.py            # Customer/Product/Order cleansing, dedup & DQ tests
    ├── test_gold_and_sql.py                 # Gold aggregation & all 4 SQL report tests
    └── test_pipeline_e2e.py                 # Full E2E pipeline & profit reconciliation on real data
```

---

## Local Development & Testing

### 1. Build the Python Wheel (`.whl`)
```bash
uv build --wheel
# Output: dist/pei_ecommerce-1.0.0-py3-none-any.whl
```

### 2. Run Unit & End-to-End Tests
```bash
uv venv --python 3.12 .venv
uv pip install --python .venv/bin/python -e ".[dev]"
.venv/bin/pytest
```

### 3. Run the Full Pipeline Locally via Wheel Entry Point
```bash
.venv/bin/pei-pipeline \
  --env dev \
  --source-base-path . \
  --table-format parquet \
  --no-catalog-namespace
```

---

## Databricks Asset Bundle Deployment (`dev` / `qa` / `prod`)

### 1. Validate Bundle Configuration
```bash
databricks bundle validate --strict -t dev
databricks bundle validate --strict -t qa
databricks bundle validate --strict -t prod
```

### 2. Deploy Wheel & Resources per Environment
```bash
# Development (default target, schedule PAUSED, catalog=pei_dev)
databricks bundle deploy -t dev

# QA (catalog=pei_qa, fail_on_error=true)
databricks bundle deploy -t qa

# Production (mode=production, schedule UNPAUSED, catalog=pei_prod)
databricks bundle deploy -t prod
```

### 3. Upload Raw Files to the Target Unity Catalog Volume & Run the Job
```bash
databricks fs cp Orders.json   dbfs:/Volumes/pei_dev/bronze/raw_landing/Orders.json
databricks fs cp Customer.xlsx dbfs:/Volumes/pei_dev/bronze/raw_landing/Customer.xlsx
databricks fs cp Products.csv  dbfs:/Volumes/pei_dev/bronze/raw_landing/Products.csv

databricks bundle run pei_ecommerce_etl_job -t dev
```

---

## Assumptions & Notes

- **Primary Keys**: `row_id` uniquely identifies order line items in `Orders.json`; `customer_id` uniquely identifies customers; `product_id` uniquely identifies products after deterministic deduplication.
- **Profit Rounding**: `profit` is rounded to 2 decimal places in `silver.enriched_orders` and in all downstream Gold aggregations (`agg_profit` and SQL reports), configurable via `transformations.profit_decimal_places`.
- **Unmatched Products & Null Customer Names**: Preserved via `LEFT JOIN` with `Unknown` fallback (configurable via `transformations.unknown_placeholder`) and tracked with `has_product_match` / `is_customer_name_missing` flags to prevent silent revenue/profit leakage.
- **Unity Catalog**: Target catalogs (`pei_dev`, `pei_qa`, `pei_prod`) are expected to exist in Unity Catalog; schemas (`bronze`, `silver`, `gold`) and managed Volumes (`raw_landing`, `quarantine`) are declared in [resources/pei_unity_catalog.schema.yml](resources/pei_unity_catalog.schema.yml).
