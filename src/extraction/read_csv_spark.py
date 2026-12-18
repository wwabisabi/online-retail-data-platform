
from pathlib import Path

from src.utils.spark_session import get_spark_session
from src.transformations.schema import SOURCE_SCHEMA


PROJECT_ROOT = Path(__file__).resolve().parents[2]
INPUT_DIR = PROJECT_ROOT / "data/interim/extracted"


def read_source_file(spark, filename: str):
    file_path = INPUT_DIR / filename

    return (
        spark.read
        .option("header", True)
        .option("encoding", "UTF-8")
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .schema(SOURCE_SCHEMA)
        .csv(str(file_path))
    )


def main():
    spark = get_spark_session()

    try:
        files = [
            "year_2009_2010.csv",
            "year_2010_2011.csv",
        ]

        for filename in files:
            df = read_source_file(spark, filename)

            print(f"\n{'=' * 60}")
            print(f"FILE: {filename}")
            print(f"{'=' * 60}")

            print(f"Rows: {df.count():,}")

            print("\nSchema:")
            df.printSchema()

            print("\nFirst 5 rows:")
            df.show(5, truncate=False)

            print("\nMissing values:")
            from pyspark.sql.functions import col, sum, when

            missing = df.select([
                sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
                for c in df.columns
            ])

            missing.show(truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
