
from datetime import datetime
from decimal import Decimal

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
    DecimalType,
    LongType,
)

from src.transformations.cleaning import clean_and_cast
from src.transformations.classification import classify_records
from src.transformations.features import add_time_features


def test_clean_and_cast(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", StringType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("Price", StringType(), True),
        StructField("Customer ID", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("source_sheet", StringType(), True),
        StructField("source_row", StringType(), True),
    ])

    data = [
        (
            "  536365  ", " 85123A ", "  Product A  ",
            "2", "2010-12-01 08:26:00", "3.50",
            "12345", " United Kingdom ",
            "Year 2010-2011", "2",
        ),
        (
            "536366", "71053", "   ",
            "1", "2010-12-01 08:30:00", "5.00",
            None, "United Kingdom",
            "Year 2010-2011", "3",
        ),
    ]

    df = spark.createDataFrame(data, schema)
    result = clean_and_cast(df)

    rows = result.orderBy("source_row").collect()

    assert result.count() == 2
    assert rows[0]["Invoice"] == "536365"
    assert rows[0]["StockCode"] == "85123A"
    assert rows[0]["Description"] == "Product A"
    assert rows[0]["Quantity"] == 2
    assert rows[0]["Price"] == Decimal("3.5000")
    assert rows[0]["Customer ID"] == 12345

    assert rows[1]["Description"] is None
    assert rows[1]["Customer ID"] is None


def test_classify_records(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("Price", DecimalType(12, 4), True),
        StructField("Customer ID", LongType(), True),
        StructField("Description", StringType(), True),
    ])

    data = [
        ("536365", 2, Decimal("3.5000"), 12345, "Product A"),
        ("C536366", -1, Decimal("5.0000"), 12345, "Product B"),
        ("536367", -2, Decimal("0.0000"), None, None),
        ("536368", 1, Decimal("0.0000"), None, "Product C"),
        ("536369", 1, Decimal("-2.0000"), 12345, "Product D"),
    ]

    df = spark.createDataFrame(data, schema)
    result = classify_records(df)

    actual = {
        row["Invoice"]: row
        for row in result.collect()
    }

    assert actual["536365"]["record_type"] == "standard_sale"
    assert actual["C536366"]["record_type"] == "cancelled_invoice"
    assert actual["536367"]["record_type"] == "operational_adjustment"
    assert actual["536368"]["record_type"] == "zero_price_record"
    assert actual["536369"]["record_type"] == "negative_price_record"

    assert actual["536365"]["line_amount"] == Decimal("7.0000")
    assert actual["536367"]["line_amount"] == Decimal("0.0000")

    # Отрицательное количество само по себе не означает возврат.
    assert actual["536367"]["record_type"] != "return"


def test_add_time_features(spark):
    schema = StructType([
        StructField("InvoiceDate", TimestampType(), True),
    ])

    data = [
        (datetime(2011, 12, 3, 10, 30, 0),),
        (datetime(2011, 12, 4, 10, 30, 0),),
        (datetime(2011, 12, 5, 10, 30, 0),),
    ]

    df = spark.createDataFrame(data, schema)
    result = add_time_features(df)

    rows = result.orderBy("InvoiceDate").collect()

    assert result.count() == 3
    assert rows[0]["invoice_year"] == 2011
    assert rows[0]["invoice_month"] == 12
    assert rows[0]["invoice_quarter"] == 4
    assert rows[0]["invoice_year_month"] == "2011-12"
    assert rows[0]["is_weekend"] is True
    assert rows[1]["is_weekend"] is True
    assert rows[2]["is_weekend"] is False

def test_classification_edge_cases(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("Price", DecimalType(12, 4), True),
        StructField("Customer ID", LongType(), True),
        StructField("Description", StringType(), True),
    ])

    data = [
        # Отмена имеет приоритет над остальными условиями.
        ("C100", -1, Decimal("-5.0000"), 100, "Product A"),

        # Отрицательная цена имеет приоритет над корректировкой.
        ("101", -1, Decimal("-2.0000"), 100, "Product B"),

        # Отрицательное количество и положительная цена.
        ("102", -1, Decimal("5.0000"), 100, "Product C"),

        # Нулевое количество.
        ("103", 0, Decimal("5.0000"), 100, "Product D"),

        # NULL в цене.
        ("104", 1, None, 100, "Product E"),

        # NULL в идентификаторе счёта.
        (None, 1, Decimal("5.0000"), 100, "Product F"),
    ]

    df = spark.createDataFrame(data, schema)
    result = classify_records(df)

    rows = {
        row["Description"]: row
        for row in result.collect()
    }

    assert rows["Product A"]["record_type"] == "cancelled_invoice"
    assert rows["Product B"]["record_type"] == "negative_price_record"
    assert rows["Product C"]["record_type"] == "other_nonstandard_record"
    assert rows["Product D"]["record_type"] == "other_nonstandard_record"
    assert rows["Product E"]["record_type"] == "other_nonstandard_record"
    assert rows["Product F"]["record_type"] == "standard_sale"

    assert rows["Product A"]["is_cancelled_invoice"] is True
    assert rows["Product B"]["is_negative_price"] is True
    assert rows["Product C"]["is_negative_quantity"] is True
    assert rows["Product E"]["is_zero_price"] is False
    assert rows["Product F"]["is_cancelled_invoice"] is False