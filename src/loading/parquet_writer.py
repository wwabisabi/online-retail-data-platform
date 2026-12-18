
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession


def write_parquet_tables(
    spark: SparkSession,
    tables: dict[str, DataFrame],
    output_path: Path,
) -> dict[str, int]:
    """Write DataFrames to Parquet and validate saved row counts."""

    saved_counts = {}

    for table_name, table_df in tables.items():
        table_path = output_path / table_name

        expected_count = table_df.count()

        (
            table_df.write
            .mode("overwrite")
            .parquet(str(table_path))
        )

        saved_df = spark.read.parquet(str(table_path))
        saved_count = saved_df.count()

        if saved_count != expected_count:
            raise ValueError(
                f"{table_name}: saved {saved_count:,} rows, "
                f"expected {expected_count:,}"
            )

        saved_counts[table_name] = saved_count

        print(
            f"{table_name}: {saved_count:,} rows — saved and validated"
        )

    return saved_counts
