
from decimal import Decimal

import pytest

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    LongType,
    BooleanType,
    DecimalType,
)

from src.quality.validate_parquet import (
    check_type,
    check_not_null,
    check_unique,
    check_foreign_key,
    check_line_amount,
    check_classification,
    check_source_rows,
)


def test_check_type_passes(spark):
    df = spark.createDataFrame(
        [(100,)],
        ["customer_id"],
    )

    check_type(
        df,
        "customer_id",
        LongType(),
        "dim_customers",
    )


def test_check_type_detects_wrong_type(spark):
    df = spark.createDataFrame(
        [("100",)],
        ["customer_id"],
    )

    with pytest.raises(ValueError, match="expected"):
        check_type(
            df,
            "customer_id",
            LongType(),
            "dim_customers",
        )


def test_check_not_null_detects_null(spark):
    df = spark.createDataFrame(
        [("A",), (None,)],
        ["stock_code"],
    )

    with pytest.raises(ValueError, match="NULL"):
        check_not_null(df, "stock_code", "dim_products")


def test_check_unique_detects_duplicates(spark):
    df = spark.createDataFrame(
        [("A",), ("A",), ("B",)],
        ["stock_code"],
    )

    with pytest.raises(ValueError, match="duplicate"):
        check_unique(df, "stock_code", "dim_products")


def test_check_foreign_key_detects_unmatched_keys(spark):
    fact = spark.createDataFrame(
        [(100,), (200,)],
        ["customer_id"],
    )

    dimension = spark.createDataFrame(
        [(100,)],
        ["customer_id"],
    )

    with pytest.raises(ValueError, match="unmatched"):
        check_foreign_key(
            fact,
            dimension,
            "customer_id",
            "customer_id",
            "fact -> customers",
        )


def test_check_line_amount_detects_incorrect_amount(spark):
    schema = StructType([
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DecimalType(12, 4), True),
        StructField("line_amount", DecimalType(23, 4), True),
    ])

    df = spark.createDataFrame(
        [
            (2, Decimal("3.0000"), Decimal("5.0000")),
        ],
        schema,
    )

    with pytest.raises(ValueError, match="incorrect"):
        check_line_amount(df)


def test_check_classification_detects_inconsistency(spark):
    schema = StructType([
        StructField("is_cancelled_invoice", BooleanType(), True),
        StructField("invoice_id", StringType(), True),
        StructField("is_negative_quantity", BooleanType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("is_zero_price", BooleanType(), True),
        StructField("unit_price", DecimalType(12, 4), True),
        StructField("is_negative_price", BooleanType(), True),
    ])

    df = spark.createDataFrame(
        [
            (
                False,
                "C100",
                False,
                1,
                False,
                Decimal("5.0000"),
                False,
            )
        ],
        schema,
    )

    with pytest.raises(ValueError, match="inconsistencies"):
        check_classification(df)


def test_check_source_rows_detects_duplicates(spark):
    df = spark.createDataFrame(
        [
            ("2009-2010:1",),
            ("2009-2010:1",),
        ],
        ["fact_line_id"],
    )

    with pytest.raises(ValueError, match="not unique"):
        check_source_rows(df)
