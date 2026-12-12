-- =============================================================================
-- PEI E-commerce Sales Analytics - Required SQL Aggregate Queries
-- =============================================================================
-- Usage in Databricks SQL / Lakeflow SQL Task:
--   Replace :catalog and :gold_schema parameters (e.g., pei_dev.gold, pei_qa.gold, pei_prod.gold)
-- =============================================================================

-- 1. Profit by Year
SELECT
    order_year,
    ROUND(SUM(total_profit), 2) AS total_profit,
    SUM(order_line_count) AS order_line_count,
    SUM(total_quantity) AS total_quantity
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.agg_profit')
GROUP BY order_year
ORDER BY order_year;

-- 2. Profit by Year + Product Category
SELECT
    order_year,
    category,
    ROUND(SUM(total_profit), 2) AS total_profit,
    SUM(order_line_count) AS order_line_count,
    SUM(total_quantity) AS total_quantity
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.agg_profit')
GROUP BY order_year, category
ORDER BY order_year, category;

-- 3. Profit by Customer
SELECT
    customer_id,
    customer_name,
    ROUND(SUM(total_profit), 2) AS total_profit,
    SUM(order_line_count) AS order_line_count,
    SUM(total_quantity) AS total_quantity
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.agg_profit')
GROUP BY customer_id, customer_name
ORDER BY total_profit DESC, customer_id;

-- 4. Profit by Customer + Year
SELECT
    customer_id,
    customer_name,
    order_year,
    ROUND(SUM(total_profit), 2) AS total_profit,
    SUM(order_line_count) AS order_line_count,
    SUM(total_quantity) AS total_quantity
FROM IDENTIFIER(:catalog || '.' || :gold_schema || '.agg_profit')
GROUP BY customer_id, customer_name, order_year
ORDER BY customer_id, order_year;
