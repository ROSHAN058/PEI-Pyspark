# What Your Transformations Do — End-to-End Walkthrough

## 1. The Big Picture

You take 3 messy source files and turn them into 4 business reports:

```mermaid
flowchart LR
    A["Customer.xlsx<br/>Orders.json<br/>Products.csv"] -->|"Bronze: copy as-is + audit columns"| B["raw_customers<br/>raw_orders<br/>raw_products"]
    B -->|"Silver: clean, type, dedupe"| C["enriched_customers<br/>enriched_orders<br/>enriched_products"]
    C -->|"Silver: join"| D["order_information"]
    D -->|"Gold: GROUP BY"| E["agg_profit"]
    E -->|"SQL"| F["4 profit reports"]
```

| Layer | Question it answers | Code |
| --- | --- | --- |
| **Bronze** | "Get the data in safely, change nothing important." | [bronze.py](file:///home/dohack/github_repos/PEI-Pyspark/src/pei_ecommerce/transforms/bronze.py) |
| **Silver** | "Make the data correct and joinable." | [silver.py](file:///home/dohack/github_repos/PEI-Pyspark/src/pei_ecommerce/transforms/silver.py) |
| **Gold** | "Summarise it for the business." | [gold.py](file:///home/dohack/github_repos/PEI-Pyspark/src/pei_ecommerce/transforms/gold.py) |
| **SQL reports** | "Answer the 4 specific questions." | [sql_reports.py](file:///home/dohack/github_repos/PEI-Pyspark/src/pei_ecommerce/transforms/sql_reports.py) |

Every layer follows the same rhythm: **read → transform → write → read back → run quality checks**.

---

## 2. Bronze — `ingest_raw_dataset`

Everything is driven by `file_sources` in `pei_config.json`, so one function handles all three files.

1. **Build the path**: `source_landing_path[env]` + `file_name` (e.g. `/Volumes/pei_dev/bronze/raw_landing/Orders.json`).
2. **Read** with an *explicit schema* (`rawDataReader`) — no `inferSchema` scan, and column types are predictable. Excel options are normalised (`header` vs `headerRows`) depending on whether you run locally or on Databricks.
3. **Rename columns** (`apply_column_mapping`): `"Customer ID"` → `customer_id`, etc. Uses backticks so names with spaces/dashes work.
4. **Stamp audit columns** (`attach_metadata`): `_ingested_at`, `_source_file`, `_env`.
5. **Write** as Delta in **append** mode with Change Data Feed on.

> Because Bronze **appends**, running it twice stores the file twice. That is why Silver starts with `latest_batch` (below).

---

## 3. Silver — Building Blocks

### 3.1 `latest_batch`
Finds `MAX(_ingested_at)` and keeps only rows from that load. Result: Silver always reflects the *newest* Bronze run, not the accumulated history.

### 3.2 `deduplicate_by_key`
Keeps exactly **one row per key**:
```text
partition by key → order by (_ingested_at desc, your tie-breakers) → row_number() == 1
```
The tie-breakers make the choice **deterministic** (same input ⇒ same output every run).

### 3.3 `_safe_to_date`
Tries several date formats and takes the first that parses: `d/M/yyyy`, `yyyy-MM-dd`, `d-M-yyyy`, `M/d/yyyy`, `yyyy/MM/dd`, then Spark's default. Uses `try_to_date` so a bad value becomes `NULL` instead of crashing the job (Databricks has ANSI mode on). This is the fix for the earlier `null_order_date: 9994` error.

### 3.4 Cleaning helpers (and their regex)

| Helper | What it does | Key regex |
| --- | --- | --- |
| `clean_customer_name` | Fix look-alike characters, drop junk | `0→o`, `1→l`, `5→s`, `@→a`, `!→i`, then `[^a-zA-Z ]` removes everything that isn't a letter/space |
| `clean_phone_number` | Normalise to `(XXX) XXX-XXXX` or `NULL` | `(?i)x\s*\d+\s*$` strip extension · `\D` keep digits only · `^001\d{10}$` / `^1\d{10}$` strip US prefix · `^-\d+$` reject negative Excel garbage |
| `clean_postal_code` | `1234.0` → `1234` → `01234` (US only) | `\.0$` strip float suffix · `^\d{1,4}$` short ZIP → `lpad(…,5,"0")` |
| `clean_address` | Multi-line → one line | `[\r\n]+` → `", "` · `\s+` → `" "` |
| `clean_whitespace` | Product names | `\u00a0` (non-breaking space) → `" "` · `\s+` → `" "` |

Regex cheat-sheet: `^`/`$` = start/end · `\d` digit · `\D` non-digit · `\s` whitespace · `+` one or more · `{10}` exactly ten · `[^...]` "anything *except*" · `(?i)` ignore case.

---

## 4. Silver — The Four Tables

### `enriched_customers` (`transform_customers`)
1. `latest_batch`
2. Clean every column in **one** `withColumns` call (shallow query plan): trim ids, clean name/phone/address/postal code, lower-case email, empty string → `NULL`.
3. Drop rows with blank `customer_id`.
4. Dedupe on `customer_id`, preferring: newest load → has a name → has a phone → alphabetical.
5. Add flags: `is_valid_phone` (phone survived cleaning), `is_customer_name_missing`.

### `enriched_products` (`transform_products`)
1. `latest_batch`, trim strings, clean product name, cast price to `double`.
2. Drop blank `product_id`.
3. Dedupe on `product_id` (prefer highest price → state → name). **Why it matters:** the source has duplicate product ids; if left in, joining orders to products would *multiply order rows and inflate profit*.

### `enriched_orders` (`transform_orders`)
1. `latest_batch`.
2. Parse `order_date`, `ship_date` with `_safe_to_date`; derive `order_year = year(order_date)`.
3. Cast `row_id`→bigint, `quantity`→int, `price/discount/profit`→double; **round price and profit to 2 decimals**.
4. Dedupe on `row_id` (the true line-item key — `order_id` repeats across lines, so it can't be the key).

### `order_information` (`build_order_information`)
```text
enriched_orders
  LEFT JOIN broadcast(customers[customer_id, customer_name, country])  ON customer_id
  LEFT JOIN broadcast(products [product_id, category, sub_category])   ON product_id
```
- **LEFT join** = no order is ever dropped, even if its customer/product is missing.
- **`coalesce(x, "Unknown")`** fills the missing attributes, so grouping later never hits `NULL`.
- **`broadcast`** ships the small tables to every executor → no expensive shuffle of the 9,994-row orders table.
- Final profit/price rounded to 2 dp again as a guarantee.

---

## 5. Gold — `build_agg_profit`

```text
order_information
  GROUP BY order_year, category, sub_category, customer_id, customer_name   ← from config
  AGG: total_profit, avg/min/max_profit, total_revenue, total_quantity,
       order_line_count, distinct_order_count
```
The grouping columns come from `transformations.gold_agg_profit` in the config, so you can change the grain without touching code. Result: **one row per (year, category, sub-category, customer)**. `customer_name` is included so the SQL reports can show names.

---

## 6. SQL Reports — `run_sql_analytics`

The 4 queries live in `sql_queries` in the config as templates:
```sql
SELECT order_year, ROUND(SUM(total_profit), {profit_decimals}) ... FROM {agg_table} GROUP BY order_year
```
For each report: fill `{agg_table}` and `{profit_decimals}` with `.format(...)` → `spark.sql(...)` → write to `target_table` → read back → quality check.

| Report | Grouped by |
| --- | --- |
| `gold_profit_by_year` | year |
| `gold_profit_by_year_category` | year + category |
| `gold_profit_by_customer` | customer |
| `gold_profit_by_customer_year` | customer + year |

---

## 7. Quality Gates — `run_checks`

All rules are computed in **one Spark pass** (a single `agg`), not one job per rule.
- `fail=True` → raises `DataQualityError` (job stops): empty table, duplicate keys, null ids, null `order_date`, null `order_year`/`total_profit`.
- `fail=False` → logs a warning only: missing names, bad phones, bad price/quantity, unmatched customers/products.

---

## 8. Worked Example (one order line)

| Stage | Value |
| --- | --- |
| Raw order | `Order Date="15/06/2023"`, `Profit=25.678`, `Customer ID=" C-1 "`, `Product ID="P-9"` |
| Bronze | `order_date="15/06/2023"`, `profit=25.678`, plus `_ingested_at` |
| Silver orders | `order_date=2023-06-15`, `order_year=2023`, `profit=25.68`, `customer_id="C-1"` |
| Silver order_information | + `customer_name="Jane Doe"`, `country="United States"`, `category="Technology"` (or `"Unknown"` if no match) |
| Gold agg_profit | summed into the row `(2023, Technology, Phones, C-1, Jane Doe)` |
| SQL report | contributes to `profit_by_year` 2023 total |

---

## 9. Things I Noticed In The Current Code

1. **[gold.py](file:///home/dohack/github_repos/PEI-Pyspark/src/pei_ecommerce/transforms/gold.py#L24)** — `groupBy(*gold_agg_profit)` fails with `TypeError` if `gold_agg_profit` is `None` (the default). The earlier safe default list was removed; the config always supplies it, so it works today, but the `None` default is a trap.
2. **`DEFAULT_NAME_REPLACEMENTS`** removes double spaces entirely (`"  " → ""`), so `"John  Doe"` becomes `"JohnDoe"` rather than `"John Doe"`. Also `0/1/5` are replaced inside *every* name, so a legitimately numeric-looking token is rewritten. Intentional trade-off, but worth knowing.
3. **`is_valid_phone`** is simply "phone is not null after cleaning" — a missing phone and a junk phone are indistinguishable.
4. **Bronze append + `latest_batch`** means history is kept in Bronze but Silver only ever sees the latest load; a partial re-load (fewer rows) would shrink Silver.
