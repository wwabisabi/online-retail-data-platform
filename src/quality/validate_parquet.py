
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
)

from src.utils.spark_session import get_spark_session

EXPECTED_RECORD_TYPES = {
    "standard_sale": 1_019_654,
    "cancelled_invoice": 19_165,
    "operational_adjustment": 3_393,
    "zero_price_record": 2_631,
    "negative_price_record": 5,
}

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_PATH = PROJECT_ROOT / "data/processed/star_schema"

EXPECTED_ROWS = {
    "fact_transactions": 1_044_848,
    "dim_customers": 5_942,
    "dim_products": 5_304,
    "dim_country": 43,
    "dim_date": 604,
}


def check_type(df, column, expected_type, table_name):
    actual_type = df.schema[column].dataType

    if actual_type != expected_type:
        raise ValueError(
            f"{table_name}.{column}: "
            f"expected {expected_type}, got {actual_type}"
        )


def check_not_null(df, column, table_name):
    null_count = df.filter(F.col(column).isNull()).count()

    if null_count:
        raise ValueError(
            f"{table_name}.{column}: {null_count} NULL values"
        )


def check_unique(df, column, table_name):
    duplicates = (
        df.groupBy(column)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicates:
        raise ValueError(
            f"{table_name}.{column}: duplicate keys found"
        )


def check_foreign_key(
    fact,
    dimension,
    fact_key,
    dimension_key,
    relationship,
):
    fact_keys = (
        fact.select(F.col(fact_key).alias("_key"))
        .filter(F.col("_key").isNotNull())
        .distinct()
    )

    dimension_keys = (
        dimension.select(F.col(dimension_key).alias("_key"))
        .distinct()
    )

    missing = (
        fact_keys.join(dimension_keys, on="_key", how="left_anti")
        .count()
    )

    if missing:
        raise ValueError(
            f"{relationship}: {missing} unmatched keys"
        )


def check_line_amount(fact):
    incorrect = fact.filter(
        F.col("line_amount")
        != F.col("quantity") * F.col("unit_price")
    ).count()

    if incorrect:
        raise ValueError(
            f"Found {incorrect} incorrect line_amount values"
        )

    print("line_amount calculation — OK")


def check_classification(fact):
    errors = fact.filter(
        (
            F.col("is_cancelled_invoice")
            != F.col("invoice_id").startswith("C")
        )
        | (
            F.col("is_negative_quantity")
            != (F.col("quantity") < 0)
        )
        | (
            F.col("is_zero_price")
            != (F.col("unit_price") == 0)
        )
        | (
            F.col("is_negative_price")
            != (F.col("unit_price") < 0)
        )
    ).count()

    if errors:
        raise ValueError(
            f"Found {errors} classification flag inconsistencies"
        )

    print("Classification flags — OK")


def check_record_types(fact):
    actual = {
        row["record_type"]: row["count"]
        for row in fact.groupBy("record_type").count().collect()
    }

    if actual != EXPECTED_RECORD_TYPES:
        raise ValueError(
            f"Unexpected record_type distribution: {actual}"
        )

    print("Record type distribution — OK")


def check_source_rows(fact):
    total_rows = fact.count()
    unique_source_rows = fact.select("fact_line_id").distinct().count()

    if total_rows != unique_source_rows:
        raise ValueError(
            "Source row identifiers are not unique: "
            f"{total_rows} rows, {unique_source_rows} unique IDs"
        )

    print("Source row preservation — OK")


def main():
    spark: SparkSession = get_spark_session("ParquetValidation")

    try:
        # Read all saved Parquet tables.
        tables = {
            name: spark.read.parquet(str(DATA_PATH / name))
            for name in EXPECTED_ROWS
        }

        fact = tables["fact_transactions"]
        customers = tables["dim_customers"]
        products = tables["dim_products"]
        countries = tables["dim_country"]
        dates = tables["dim_date"]

        print("1. Row count validation")

        for name, df in tables.items():
            actual = df.count()
            expected = EXPECTED_ROWS[name]

            if actual != expected:
                raise ValueError(
                    f"{name}: expected {expected}, got {actual}"
                )

            print(f"{name}: {actual:,} rows — OK")

        print("\n2. Data type validation")

        check_type(
            fact, "unit_price", DecimalType(12, 4),
            "fact_transactions"
        )
        check_type(
            fact, "line_amount", DecimalType(23, 4),
            "fact_transactions"
        )
        check_type(
            fact, "invoice_timestamp", TimestampType(),
            "fact_transactions"
        )
        check_type(
            fact, "invoice_date", DateType(),
            "fact_transactions"
        )
        check_type(
            fact, "quantity", IntegerType(),
            "fact_transactions"
        )
        check_type(
            fact, "customer_id", LongType(),
            "fact_transactions"
        )
        check_type(
            customers, "customer_id", LongType(),
            "dim_customers"
        )
        check_type(
            products, "stock_code", StringType(),
            "dim_products"
        )
        check_type(
            countries, "country", StringType(),
            "dim_country"
        )
        check_type(
            dates, "date", DateType(),
            "dim_date"
        )
        check_type(
            dates, "date_key", IntegerType(),
            "dim_date"
        )

        print("All expected data types — OK")

        print("\n3. NULL validation")

        required_columns = {
            "fact_transactions": [
                "fact_line_id",
                "invoice_id",
                "stock_code",
                "country",
                "date_key",
                "invoice_date",
                "invoice_timestamp",
                "quantity",
                "unit_price",
                "line_amount",
            ],
            "dim_customers": ["customer_id"],
            "dim_products": ["stock_code"],
            "dim_country": ["country"],
            "dim_date": ["date_key", "date"],
        }

        for table_name, columns in required_columns.items():
            for column in columns:
                check_not_null(
                    tables[table_name], column, table_name
                )

        # Customer ID is intentionally nullable in the fact table.
        missing_customers = fact.filter(
            F.col("customer_id").isNull()
        ).count()

        print("Required columns contain no NULL values — OK")
        print(
            f"Fact rows without Customer ID: "
            f"{missing_customers:,} (allowed)"
        )

        print("\n4. Unique key validation")

        unique_keys = {
            "fact_transactions": ("fact_line_id", fact),
            "dim_customers": ("customer_id", customers),
            "dim_products": ("stock_code", products),
            "dim_country": ("country", countries),
            "dim_date": ("date_key", dates),
        }

        for table_name, (key, df) in unique_keys.items():
            check_unique(df, key, table_name)
            print(f"{table_name}.{key} — unique")

        print("\n5. Foreign key validation")

        relationships = [
            (fact, customers, "customer_id", "customer_id",
             "fact -> customers"),
            (fact, products, "stock_code", "stock_code",
             "fact -> products"),
            (fact, countries, "country", "country",
             "fact -> country"),
            (fact, dates, "date_key", "date_key",
             "fact -> dates"),
        ]

        print("\n6. Business rule validation")

        check_line_amount(fact)
        check_classification(fact)
        check_record_types(fact)
        check_source_rows(fact)

        for args in relationships:
            check_foreign_key(*args)
            print(f"{args[4]} — OK")

        print("\nSUCCESS: All saved Parquet tables validated.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
