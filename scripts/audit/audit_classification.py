
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.transformations.classification import classify_records


def main():
    spark = get_spark_session("ClassificationAudit")

    df = spark.read.parquet("data/interim/cleaned")

    classified = classify_records(df)

    print("\n========== ROW COUNTS ==========")
    print(f"Before: {df.count():,}")
    print(f"After:  {classified.count():,}")

    print("\n========== RECORD TYPES ==========")
    classified.groupBy("record_type").count().orderBy(
        F.desc("count")
    ).show(truncate=False)

    print("\n========== NULL RECORD TYPES ==========")
    print(
        classified.filter(
            F.col("record_type").isNull()
        ).count()
    )

    print("\n========== FLAG CONSISTENCY ==========")

    checks = [
        (
            "cancelled_flag",
            F.col("is_cancelled_invoice")
            != F.coalesce(F.col("Invoice").startswith("C"), F.lit(False))
        ),
        (
            "negative_quantity_flag",
            F.col("is_negative_quantity")
            != (F.col("Quantity") < 0)
        ),
        (
            "zero_price_flag",
            F.col("is_zero_price")
            != (F.col("Price") == 0)
        ),
        (
            "negative_price_flag",
            F.col("is_negative_price")
            != (F.col("Price") < 0)
        ),
    ]

    for name, condition in checks:
        count = classified.filter(condition).count()
        print(f"{name}: {count}")

    print("\n========== LINE AMOUNT VALIDATION ==========")

    invalid_amounts = classified.filter(
        ~F.col("line_amount").eqNullSafe(
            F.col("Quantity") * F.col("Price")
        )
    ).count()

    print(f"Incorrect line_amount values: {invalid_amounts}")

    print("\n========== OVERLAPPING FLAGS ==========")

    classified.select(
        F.count(
            F.when(
                F.col("is_cancelled_invoice")
                & F.col("is_negative_quantity"),
                1
            )
        ).alias("cancelled_and_negative_quantity"),

        F.count(
            F.when(
                F.col("is_negative_price")
                & F.col("is_zero_price"),
                1
            )
        ).alias("negative_and_zero_price"),
    ).show()

    output_path = "data/interim/classified"

    classified.write.mode("overwrite").parquet(output_path)

    saved = spark.read.parquet(output_path)

    assert saved.count() == 1_044_848

    print("\nClassification Parquet saved successfully.")

    spark.stop()


if __name__ == "__main__":
    main()
