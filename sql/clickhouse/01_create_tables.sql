
CREATE TABLE IF NOT EXISTS dim_customers
(
    customer_id Int64
)
ENGINE = MergeTree
ORDER BY customer_id;


CREATE TABLE IF NOT EXISTS dim_products
(
    stock_code String,
    product_description Nullable(String)
)
ENGINE = MergeTree
ORDER BY stock_code;


CREATE TABLE IF NOT EXISTS dim_country
(
    country String
)
ENGINE = MergeTree
ORDER BY country;


CREATE TABLE IF NOT EXISTS dim_date
(
    date_key UInt32,
    date Date,
    year UInt16,
    quarter UInt8,
    month UInt8,
    month_name String,
    day UInt8,
    day_of_week UInt8,
    day_name String,
    is_weekend UInt8
)
ENGINE = MergeTree
ORDER BY date_key;


CREATE TABLE IF NOT EXISTS fact_transactions
(
    fact_line_id String,
    invoice_id String,
    stock_code String,
    customer_id Nullable(Int64),
    country String,
    date_key UInt32,
    invoice_date Date,
    invoice_timestamp DateTime64(6, 'UTC'),
    quantity Int32,
    unit_price Decimal(12, 4),
    line_amount Decimal(23, 4),
    source_description Nullable(String),
    record_type LowCardinality(String),
    is_cancelled_invoice UInt8,
    is_negative_quantity UInt8,
    is_zero_price UInt8,
    is_negative_price UInt8,
    is_missing_customer_id UInt8,
    is_missing_description UInt8,
    invoice_year UInt16,
    invoice_month UInt8,
    invoice_day UInt8,
    invoice_hour UInt8,
    invoice_weekday UInt8,
    is_weekend UInt8,
    source_sheet String,
    source_row UInt32
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(invoice_date)
ORDER BY (invoice_date, invoice_id, fact_line_id);
