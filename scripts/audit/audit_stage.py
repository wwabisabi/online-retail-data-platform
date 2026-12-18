
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from src.utils.spark_session import get_spark_session


def main():
    spark = get_spark_session("Stage2_5_CleaningAudit")

    paths = {
        "2009-2010": "data/interim/extracted/year_2009_2010.csv",
        "2010-2011": "data/interim/extracted/year_2010_2011.csv",
    }

    text_columns = [
        "Invoice",
        "StockCode",
        "Description",
        "InvoiceDate",
        "Price",
        "Customer ID",
        "Country",
    ]

    for period, path in paths.items():
        print(f"\n========== {period} ==========")

        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .option("nullValue", "__NULL_SENTINEL__")
            .csv(path)
        )

        total = df.count()
        print(f"Total rows: {total:,}")

        print("\n--- Empty and whitespace-only values ---")

        expressions = []

        for column in text_columns:
            expressions.append(
                F.count(
                    F.when(
                        F.col(column).isNull()
                        | (F.trim(F.col(column)) == ""),
                        1
                    )
                ).alias(column)
            )

        df.select(expressions).show(truncate=False)

        print("\n--- Conversion failures ---")

        checked = (
            df
            .withColumn(
                "_quantity",
                F.expr("try_cast(Quantity AS INT)")
            )
            .withColumn(
                "_price",
                F.expr("try_cast(Price AS DECIMAL(12,4))")
            )
            .withColumn(
                "_customer_id",
                F.expr("try_cast(`Customer ID` AS BIGINT)")
            )
            .withColumn(
                "_invoice_date",
                F.expr("try_cast(InvoiceDate AS TIMESTAMP)")
            )
        )

        checks = [
            (
                "Quantity",
                F.col("Quantity").isNotNull()
                & (F.trim("Quantity") != "")
                & F.col("_quantity").isNull()
            ),
            (
                "Price",
                F.col("Price").isNotNull()
                & (F.trim("Price") != "")
                & F.col("_price").isNull()
            ),
            (
                "Customer ID",
                F.col("Customer ID").isNotNull()
                & (F.trim("Customer ID") != "")
                & F.col("_customer_id").isNull()
            ),
            (
                "InvoiceDate",
                F.col("InvoiceDate").isNotNull()
                & (F.trim("InvoiceDate") != "")
                & F.col("_invoice_date").isNull()
            ),
        ]

        for name, condition in checks:
            count = checked.filter(condition).count()
            print(f"{name}: failed conversions = {count:,}")

        print("\n--- Numeric ranges ---")

        checked.select(
            F.min("_quantity").alias("min_quantity"),
            F.max("_quantity").alias("max_quantity"),
            F.min("_price").alias("min_price"),
            F.max("_price").alias("max_price"),
            F.min("_customer_id").alias("min_customer_id"),
            F.max("_customer_id").alias("max_customer_id"),
        ).show()

        print("\n--- Sample suspicious values ---")

        suspicious = checked.filter(
            F.col("Quantity").isNotNull()
            & (F.trim("Quantity") != "")
            & F.col("_quantity").isNull()
            | (
                F.col("Price").isNotNull()
                & (F.trim("Price") != "")
                & F.col("_price").isNull()
            )
            | (
                F.col("Customer ID").isNotNull()
                & (F.trim("Customer ID") != "")
                & F.col("_customer_id").isNull()
            )
            | (
                F.col("InvoiceDate").isNotNull()
                & (F.trim("InvoiceDate") != "")
                & F.col("_invoice_date").isNull()
            )
        )

        suspicious.select(
            "Invoice",
            "StockCode",
            "Quantity",
            "InvoiceDate",
            "Price",
            "Customer ID",
            "Country",
        ).show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
