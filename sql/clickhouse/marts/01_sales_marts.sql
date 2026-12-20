
-- Remove obsolete view. It is replaced by two customer marts.
DROP VIEW IF EXISTS mart_customer_sales;


-- ============================================================
-- 1. DAILY SALES
-- Grain: one row per calendar day
-- ============================================================

CREATE OR REPLACE VIEW mart_daily_sales AS
SELECT
    invoice_date AS sales_date,

    count() AS sales_lines,
    uniqExact(invoice_id) AS invoice_count,
    sum(quantity) AS units_sold,
    sum(line_amount) AS sales_amount,
    uniqExactIf(customer_id, customer_id IS NOT NULL)
        AS unique_customers,

    sum(line_amount)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_invoice_value,

    sum(quantity)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_units_per_invoice

FROM fact_transactions
WHERE record_type = 'standard_sale'
GROUP BY sales_date;


-- ============================================================
-- 2. MONTHLY SALES
-- Grain: one row per calendar month
-- ============================================================

CREATE OR REPLACE VIEW mart_monthly_sales AS
SELECT
    toStartOfMonth(invoice_date) AS sales_month,
    toYear(invoice_date) AS year,
    toMonth(invoice_date) AS month,

    count() AS sales_lines,
    uniqExact(invoice_id) AS invoice_count,
    sum(quantity) AS units_sold,
    sum(line_amount) AS sales_amount,
    uniqExactIf(customer_id, customer_id IS NOT NULL)
        AS unique_customers,

    sum(line_amount)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_invoice_value,

    sum(quantity)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_units_per_invoice

FROM fact_transactions
WHERE record_type = 'standard_sale'
GROUP BY
    sales_month,
    year,
    month;


-- ============================================================
-- 3. PRODUCT SALES
-- Grain: one row per product
-- ============================================================

CREATE OR REPLACE VIEW mart_product_sales AS
SELECT
    f.stock_code,
    p.product_description,

    count() AS sales_lines,
    uniqExact(f.invoice_id) AS invoice_count,
    sum(f.quantity) AS units_sold,
    sum(f.line_amount) AS sales_amount,

    uniqExactIf(f.customer_id, f.customer_id IS NOT NULL)
        AS unique_customers,

    sum(f.line_amount)
        / nullIf(sum(f.quantity), 0)
        AS average_unit_price

FROM fact_transactions AS f
LEFT JOIN dim_products AS p
    ON f.stock_code = p.stock_code

WHERE f.record_type = 'standard_sale'

GROUP BY
    f.stock_code,
    p.product_description;


-- ============================================================
-- 4. CUSTOMER ACTIVITY
-- Grain: one row per customer per calendar month
-- ============================================================

CREATE OR REPLACE VIEW mart_customer_activity AS
SELECT
    customer_id,
    toStartOfMonth(invoice_date) AS activity_month,

    toYear(invoice_date) AS year,
    toMonth(invoice_date) AS month,

    count() AS sales_lines,
    uniqExact(invoice_id) AS invoice_count,
    sum(quantity) AS units_sold,
    sum(line_amount) AS sales_amount,

    uniqExact(invoice_date) AS active_days,

    sum(line_amount)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_invoice_value

FROM fact_transactions

WHERE record_type = 'standard_sale'
  AND customer_id IS NOT NULL

GROUP BY
    customer_id,
    activity_month,
    year,
    month;


-- ============================================================
-- 5. CUSTOMER METRICS
-- Grain: one row per customer for the entire dataset period
-- ============================================================

CREATE OR REPLACE VIEW mart_customer_metrics AS
SELECT
    customer_id,

    count() AS sales_lines,
    uniqExact(invoice_id) AS invoice_count,
    sum(quantity) AS units_sold,
    sum(line_amount) AS sales_amount,

    min(invoice_date) AS first_purchase_date,
    max(invoice_date) AS last_purchase_date,

    uniqExact(toStartOfMonth(invoice_date)) AS active_months,

    sum(line_amount)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_invoice_value

FROM fact_transactions

WHERE record_type = 'standard_sale'
  AND customer_id IS NOT NULL

GROUP BY customer_id;


-- ============================================================
-- 6. COUNTRY SALES
-- Grain: one row per country
-- ============================================================

CREATE OR REPLACE VIEW mart_country_sales AS
SELECT
    country,

    count() AS sales_lines,
    uniqExact(invoice_id) AS invoice_count,
    sum(quantity) AS units_sold,
    sum(line_amount) AS sales_amount,

    uniqExactIf(customer_id, customer_id IS NOT NULL)
        AS unique_customers,

    sum(line_amount)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_invoice_value,

    sum(quantity)
        / nullIf(uniqExact(invoice_id), 0)
        AS average_units_per_invoice

FROM fact_transactions

WHERE record_type = 'standard_sale'

GROUP BY country;


-- ============================================================
-- 7. CANCELLATIONS
-- Grain: one row per month and country
-- ============================================================

CREATE OR REPLACE VIEW mart_cancellations AS
SELECT
    toStartOfMonth(invoice_date) AS cancellation_month,
    country,

    count() AS cancelled_lines,
    uniqExact(invoice_id) AS cancelled_invoice_count,

    sum(quantity) AS net_cancelled_units,
    sum(abs(quantity)) AS gross_cancelled_units,

    sum(line_amount) AS net_cancellation_amount,
    sum(abs(line_amount)) AS gross_cancellation_amount

FROM fact_transactions

WHERE record_type = 'cancelled_invoice'

GROUP BY
    cancellation_month,
    country;


-- ============================================================
-- 8. TOP PRODUCTS
-- Grain: one row per product
-- Source: mart_product_sales
-- ============================================================

CREATE OR REPLACE VIEW mart_top_products AS
SELECT
    stock_code,
    product_description,

    sales_lines,
    invoice_count,
    units_sold,
    sales_amount,
    unique_customers,
    average_unit_price,

    dense_rank() OVER (
        ORDER BY units_sold DESC
    ) AS units_sold_rank,

    dense_rank() OVER (
        ORDER BY sales_amount DESC
    ) AS sales_amount_rank,

    dense_rank() OVER (
        ORDER BY invoice_count DESC
    ) AS invoice_count_rank

FROM mart_product_sales;


-- ============================================================
-- 9. DATA QUALITY
-- Grain: one row per record type
-- ============================================================

CREATE OR REPLACE VIEW mart_data_quality AS
SELECT
    record_type,

    count() AS total_rows,
    uniqExact(invoice_id) AS invoice_count,

    sum(quantity) AS total_quantity,
    sum(line_amount) AS total_line_amount,

    countIf(is_missing_customer_id = 1)
        AS missing_customer_rows,

    countIf(is_missing_description = 1)
        AS missing_description_rows,

    countIf(is_negative_quantity = 1)
        AS negative_quantity_rows,

    countIf(is_zero_price = 1)
        AS zero_price_rows,

    countIf(is_negative_price = 1)
        AS negative_price_rows,

    round(
        countIf(is_missing_customer_id = 1)
        / count() * 100,
        2
    ) AS missing_customer_percentage,

    round(
        countIf(is_missing_description = 1)
        / count() * 100,
        2
    ) AS missing_description_percentage

FROM fact_transactions

GROUP BY record_type;
