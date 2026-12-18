
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def build_dimensions(df: DataFrame):
    """Build customer, product, country and date dimensions."""

    # Customers: one row per non-null Customer ID.
    dim_customers = (
        df
        .filter(F.col("Customer ID").isNotNull())
        .select(F.col("Customer ID").alias("customer_id"))
        .distinct()
    )

    # Products: retain every StockCode.
    # Select the most frequent non-null description.
    product_descriptions = (
        df
        .filter(
            F.col("StockCode").isNotNull()
            & F.col("Description").isNotNull()
        )
        .groupBy("StockCode", "Description")
        .agg(F.count("*").alias("description_frequency"))
    )

    product_window = (
        Window
        .partitionBy("StockCode")
        .orderBy(
            F.desc("description_frequency"),
            F.asc("Description"),
        )
    )

    preferred_descriptions = (
        product_descriptions
        .withColumn(
            "description_rank",
            F.row_number().over(product_window),
        )
        .filter(F.col("description_rank") == 1)
        .select(
            F.col("StockCode").alias("stock_code"),
            F.col("Description").alias("product_description"),
        )
    )

    all_products = (
        df
        .select(F.col("StockCode").alias("stock_code"))
        .distinct()
    )

    dim_products = (
        all_products
        .join(preferred_descriptions, on="stock_code", how="left")
    )

    # Countries: one row per distinct country.
    dim_country = (
        df
        .select(F.col("Country").alias("country"))
        .distinct()
    )

    # Dates: one row per calendar date.
    dim_date = (
        df
        .select(F.col("invoice_date").alias("date"))
        .distinct()
        .withColumn(
            "date_key",
            F.date_format("date", "yyyyMMdd").cast("integer"),
        )
        .withColumn("year", F.year("date"))
        .withColumn("quarter", F.quarter("date"))
        .withColumn("month", F.month("date"))
        .withColumn("month_name", F.date_format("date", "MMMM"))
        .withColumn("day", F.dayofmonth("date"))
        .withColumn("day_of_week", F.dayofweek("date"))
        .withColumn("day_name", F.date_format("date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
        .select(
            "date_key",
            "date",
            "year",
            "quarter",
            "month",
            "month_name",
            "day",
            "day_of_week",
            "day_name",
            "is_weekend",
        )
    )

    return dim_customers, dim_products, dim_country, dim_date


def build_fact(df: DataFrame) -> DataFrame:
    """Build transaction fact table at source invoice-line grain."""

    return (
        df
        .withColumn(
            "fact_line_id",
            F.concat_ws(
                ":",
                F.col("source_sheet"),
                F.col("source_row").cast("string"),
            ),
        )
        .withColumn(
            "date_key",
            F.date_format("invoice_date", "yyyyMMdd").cast("integer"),
        )
        .select(
            "fact_line_id",
            F.col("Invoice").alias("invoice_id"),
            F.col("StockCode").alias("stock_code"),
            F.col("Customer ID").alias("customer_id"),
            F.col("Country").alias("country"),
            "date_key",
            "invoice_date",
            F.col("InvoiceDate").alias("invoice_timestamp"),
            F.col("Quantity").alias("quantity"),
            F.col("Price").alias("unit_price"),
            "line_amount",
            F.col("Description").alias("source_description"),
            "record_type",
            "is_cancelled_invoice",
            "is_negative_quantity",
            "is_zero_price",
            "is_negative_price",
            "is_missing_customer_id",
            "is_missing_description",
            "invoice_year",
            "invoice_month",
            "invoice_day",
            "invoice_hour",
            "invoice_weekday",
            "is_weekend",
            "source_sheet",
            "source_row",
        )
    )
