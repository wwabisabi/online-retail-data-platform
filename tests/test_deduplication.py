from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType,
)

from decimal import Decimal

from src.transformations.deduplication import deduplicate_sheets


def test_deduplicate_sheets_preserves_maximum_multiplicity(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("Price", DecimalType(12, 4), True),
        StructField("Customer ID", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("source_sheet", StringType(), True),
        StructField("source_row", StringType(), True),
    ])

    def record(invoice, description, sheet, row):
        return (
            invoice,
            "100",
            description,
            1,
            "2010-01-01",
            Decimal("10.0000"),
            "123",
            "United Kingdom",
            sheet,
            str(row),
        )

    data_2009 = [
        record("A", "Product A", "2009-2010", 1),
        record("A", "Product A", "2009-2010", 2),
        record("B", None, "2009-2010", 3),
    ]

    data_2010 = [
        record("A", "Product A", "2010-2011", 1),
        record("B", None, "2010-2011", 2),
        record("B", None, "2010-2011", 3),
        record("C", "Product C", "2010-2011", 4),
    ]

    df_2009 = spark.createDataFrame(data_2009, schema)
    df_2010 = spark.createDataFrame(data_2010, schema)

    result = deduplicate_sheets(df_2009, df_2010)

    assert result.count() == 5

    counts = {
        row["Invoice"]: row["count"]
        for row in result.groupBy("Invoice").count().collect()
    }

    assert counts == {"A": 2, "B": 2, "C": 1}


def test_deduplicate_sheets_prefers_first_sheet_on_tie(spark):
    schema = StructType([
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", IntegerType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("Price", DecimalType(12, 4), True),
        StructField("Customer ID", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("source_sheet", StringType(), True),
        StructField("source_row", StringType(), True),
    ])

    def record(sheet, row):
        return (
            "A", "100", None, 1, "2010-01-01",
            Decimal("10.0000"), None, "United Kingdom",
            sheet, str(row),
        )

    df_2009 = spark.createDataFrame(
        [record("2009-2010", 1)],
        schema,
    )

    df_2010 = spark.createDataFrame(
        [record("2010-2011", 1)],
        schema,
    )

    result = deduplicate_sheets(df_2009, df_2010)

    rows = result.collect()

    assert len(rows) == 1
    assert rows[0]["source_sheet"] == "2009-2010"