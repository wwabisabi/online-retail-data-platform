
from pyspark.sql import functions as F

from src.utils.spark_session import get_spark_session
from src.transformations.cleaning import clean_and_cast


def main():
    spark = get_spark_session("TestCleaning")

    source_path = "data/interim/deduplicated"
    output_path = "data/interim/cleaned"

    df = spark.read.parquet(source_path)

    cleaned = clean_and_cast(df)

    print("\n========== CLEANED SCHEMA ==========")
    cleaned.printSchema()

    print("\n========== NULL COUNTS ==========")
    cleaned.select(
        F.count(F.when(F.col("Description").isNull(), 1))
        .alias("missing_description"),
        F.count(F.when(F.col("Customer ID").isNull(), 1))
        .alias("missing_customer_id"),
    ).show()

    # Save cleaned data.
    cleaned.write.mode("overwrite").parquet(output_path)

    # Read back and validate.
    saved = spark.read.parquet(output_path)

    print("\n========== PARQUET VALIDATION ==========")
    print(f"Rows after saving: {saved.count():,}")

    assert saved.count() == 1_044_848
    assert saved.schema["Price"].dataType.simpleString() == "decimal(12,4)"
    assert saved.schema["InvoiceDate"].dataType.simpleString() == "timestamp"

    print("Cleaning and Parquet validation: SUCCESS")

    spark.stop()


if __name__ == "__main__":
    main()
