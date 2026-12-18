
-- 1. DAILY SALES
CREATE OR REPLACE VIEW mart_daily_sales AS
SELECT
    invoice_date AS sales_date,
    countIf(record_type = 'standard_sale') AS transaction_rows,
    uniqExactIf(invoice_id, record_type = 'standard_sale') AS invoice_count,
    sumIf(quantity, record_type = 'standard_sale') AS units_sold,
    sumIf(line_amount, record_type = 'standard_sale') AS sales_amount,
    uniqExactIf(customer_id, record_type = 'standard_sale') AS unique_customers
FROM fact_transactions
GROUP BY sales_date;


-- 2. MONTHLY SALES
CREATE OR REPLACE VIEW mart_monthly_sales AS
SELECT
    toStartOfMonth(invoice_date) AS sales_month,
    countIf(record_type = 'standard_sale') AS transaction_rows,
    uniqExactIf(invoice_id, record_type = 'standard_sale') AS invoice_count,
    sumIf(quantity, record_type = 'standard_sale') AS units_sold,
    sumIf(line_amount, record_type = 'standard_sale') AS sales_amount,
    uniqExactIf(customer_id, record_type = 'standard_sale') AS unique_customers,
    sumIf(line_amount, record_type = 'standard_sale')
        / nullIf(uniqExactIf(invoice_id, record_type = 'standard_sale'), 0)
        AS average_invoice_value
FROM fact_transactions
GROUP BY sales_month;


-- 3. PRODUCT SALES
CREATE OR REPLACE VIEW mart_product_sales AS
SELECT
    f.stock_code,
    p.product_description,
    countIf(f.record_type = 'standard_sale') AS transaction_rows,
    uniqExactIf(f.invoice_id, f.record_type = 'standard_sale') AS invoice_count,
    sumIf(f.quantity, f.record_type = 'standard_sale') AS units_sold,
    sumIf(f.line_amount, f.record_type = 'standard_sale') AS sales_amount
FROM fact_transactions AS f
LEFT JOIN dim_products AS p
    ON f.stock_code = p.stock_code
GROUP BY
    f.stock_code,
    p.product_description;


-- 4. CUSTOMER SALES
CREATE OR REPLACE VIEW mart_customer_sales AS
SELECT
    f.customer_id,
    countIf(f.record_type = 'standard_sale') AS transaction_rows,
    uniqExactIf(f.invoice_id, f.record_type = 'standard_sale') AS invoice_count,
    sumIf(f.quantity, f.record_type = 'standard_sale') AS units_sold,
    sumIf(f.line_amount, f.record_type = 'standard_sale') AS sales_amount,
    minIf(f.invoice_date, f.record_type = 'standard_sale') AS first_purchase_date,
    maxIf(f.invoice_date, f.record_type = 'standard_sale') AS last_purchase_date
FROM fact_transactions AS f
WHERE f.customer_id IS NOT NULL
GROUP BY f.customer_id;


-- 5. COUNTRY SALES
CREATE OR REPLACE VIEW mart_country_sales AS
SELECT
    f.country,
    countIf(f.record_type = 'standard_sale') AS transaction_rows,
    uniqExactIf(f.invoice_id, f.record_type = 'standard_sale') AS invoice_count,
    uniqExactIf(f.customer_id, f.record_type = 'standard_sale') AS unique_customers,
    sumIf(f.quantity, f.record_type = 'standard_sale') AS units_sold,
    sumIf(f.line_amount, f.record_type = 'standard_sale') AS sales_amount
FROM fact_transactions AS f
GROUP BY f.country;


-- 6. CANCELLATIONS
CREATE OR REPLACE VIEW mart_cancellations AS
SELECT
    toStartOfMonth(invoice_date) AS cancellation_month,
    country,
    countIf(record_type = 'cancelled_invoice') AS cancellation_rows,
    uniqExactIf(invoice_id, record_type = 'cancelled_invoice') AS cancelled_invoices,
    sumIf(quantity, record_type = 'cancelled_invoice') AS cancelled_quantity,
    sumIf(line_amount, record_type = 'cancelled_invoice') AS cancellation_amount
FROM fact_transactions
GROUP BY
    cancellation_month,
    country;


-- 7. DATA QUALITY
CREATE OR REPLACE VIEW mart_data_quality AS
SELECT
    record_type,
    count() AS total_rows,
    countIf(is_missing_customer_id = 1) AS missing_customer_rows,
    countIf(is_missing_description = 1) AS missing_description_rows,
    countIf(is_negative_quantity = 1) AS negative_quantity_rows,
    countIf(is_zero_price = 1) AS zero_price_rows,
    countIf(is_negative_price = 1) AS negative_price_rows,
    sum(line_amount) AS total_line_amount
FROM fact_transactions
GROUP BY record_type;
