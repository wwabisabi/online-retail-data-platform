from datetime import date

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
    DecimalType,
    DateType,
)

from src.transformations.dimensions import (
    build_dimensions,
    build_fact,
)


def test_build_dimensions(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("InvoiceDate", TimestampType(), True),
        StructField("invoice_date", DateType(), True),
        StructField("Customer ID", IntegerType(), True),
        StructField("Country", StringType(), True),
    ])

    from datetime import datetime

    data = [
        ("1", "A", "Product A", 1, datetime(2011, 1, 1, 10), date(2011, 1, 1), 100, "UK"),
        ("2", "A", "Product A", 1, datetime(2011, 1, 1, 11), date(2011, 1, 1), 100, "UK"),
        ("3", "A", "Product Z", 1, datetime(2011, 1, 2, 10), date(2011, 1, 2), 200, "France"),
        ("4", "B", None, 1, datetime(2011, 1, 2, 11), date(2011, 1, 2), None, "France"),
    ]

    df = spark.createDataFrame(data, schema)

    customers, products, countries, dates = build_dimensions(df)

    assert customers.count() == 2
    assert products.count() == 2
    assert countries.count() == 2
    assert dates.count() == 2

    customer_ids = {
        row["customer_id"]
        for row in customers.collect()
    }
    assert customer_ids == {100, 200}

    product_rows = {
        row["stock_code"]: row["product_description"]
        for row in products.collect()
    }

    # При равной частоте выбирается описание
    # в алфавитном порядке.
    assert product_rows["A"] == "Product A"

    # Продукт без описания сохраняется.
    assert product_rows["B"] is None

    date_rows = {
        row["date"]: row["date_key"]
        for row in dates.collect()
    }

    assert date_rows[date(2011, 1, 1)] == 20110101
    assert date_rows[date(2011, 1, 2)] == 20110102


def test_build_fact(spark):
    schema = StructType([
        StructField("source_sheet", StringType(), True),
        StructField("source_row", StringType(), True),
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Customer ID", IntegerType(), True),
        StructField("Country", StringType(), True),
        StructField("invoice_date", StringType(), True),
        StructField("InvoiceDate", TimestampType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("Price", DecimalType(12, 4), True),
        StructField("line_amount", DecimalType(23, 4), True),
        StructField("Description", StringType(), True),
        StructField("record_type", StringType(), True),
        StructField("is_cancelled_invoice", StringType(), True),
        StructField("is_negative_quantity", StringType(), True),
        StructField("is_zero_price", StringType(), True),
        StructField("is_negative_price", StringType(), True),
        StructField("is_missing_customer_id", StringType(), True),
        StructField("is_missing_description", StringType(), True),
        StructField("invoice_year", IntegerType(), True),
        StructField("invoice_month", IntegerType(), True),
        StructField("invoice_day", IntegerType(), True),
        StructField("invoice_hour", IntegerType(), True),
        StructField("invoice_weekday", IntegerType(), True),
        StructField("is_weekend", StringType(), True),
    ])

    from datetime import datetime
    from decimal import Decimal

    data = [
        (
            "2009-2010", "15", "536365", "85123A",
            12345, "United Kingdom", "2010-12-01",
            datetime(2010, 12, 1, 8, 26),
            2, Decimal("3.5000"), Decimal("7.0000"),
            "Product A", "standard_sale",
            "false", "false", "false", "false",
            "false", "false", 2010, 12, 1, 8, 4, "false",
        )
    ]

    df = spark.createDataFrame(data, schema)

    fact = build_fact(df)
    row = fact.first()

    assert fact.count() == 1
    assert row["fact_line_id"] == "2009-2010:15"
    assert row["invoice_id"] == "536365"
    assert row["stock_code"] == "85123A"
    assert row["date_key"] == 20101201
    assert row["line_amount"] == Decimal("7.0000")