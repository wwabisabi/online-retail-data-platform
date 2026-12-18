
from pathlib import Path

from src.utils.spark_session import get_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]

BEFORE_PATH = Path("/tmp/online_retail_star_schema_before")
AFTER_PATH = PROJECT_ROOT / "data/processed/star_schema"

TABLES = [
    "fact_transactions",
    "dim_customers",
    "dim_products",
    "dim_country",
    "dim_date",
]


def main():
    spark = get_spark_session("ETLIdempotencyCheck")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("Checking ETL idempotency...\n")

        for table_name in TABLES:
            before = spark.read.parquet(
                str(BEFORE_PATH / table_name)
            )

            after = spark.read.parquet(
                str(AFTER_PATH / table_name)
            )

            before_count = before.count()
            after_count = after.count()

            if before_count != after_count:
                raise ValueError(
                    f"{table_name}: row count changed: "
                    f"{before_count} -> {after_count}"
                )

            # Проверяем полное равенство наборов строк.
            # exceptAll сохраняет кратность повторяющихся строк.
            differences_before = (
                before.exceptAll(after).limit(1).count()
            )

            differences_after = (
                after.exceptAll(before).limit(1).count()
            )

            if differences_before or differences_after:
                raise ValueError(
                    f"{table_name}: data changed after rerun"
                )

            print(
                f"{table_name}: {after_count:,} rows — "
                "identical to previous run"
            )

        print("\nSUCCESS: ETL is idempotent.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
