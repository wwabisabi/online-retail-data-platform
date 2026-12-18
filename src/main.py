
from pathlib import Path

from pyspark import StorageLevel

from src.extraction.excel_to_csv import extract_to_csv
from src.extraction.read_csv_spark import read_source_file
from src.transformations.deduplication import deduplicate_sheets
from src.transformations.cleaning import clean_and_cast
from src.transformations.classification import classify_records
from src.transformations.features import add_time_features
from src.transformations.dimensions import build_dimensions, build_fact
from src.loading.parquet_writer import write_parquet_tables
from src.utils.spark_session import get_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]

OUTPUT_PATH = PROJECT_ROOT / "data/processed/star_schema"

EXPECTED_ROWS = 1_044_848

SOURCE_FILES = {
    "2009-2010": "year_2009_2010.csv",
    "2010-2011": "year_2010_2011.csv",
}


def validate_row_count(df, expected: int, stage: str) -> int:
    actual = df.count()

    if actual != expected:
        raise ValueError(
            f"{stage}: expected {expected:,} rows, got {actual:,}"
        )

    print(f"[OK] {stage}: {actual:,} rows")
    return actual


def run_pipeline() -> None:
    spark = None
    cached_dataframes = []

    try:
        # 1. Extract Excel sheets into CSV
        print("\n=== 1. EXTRACTION ===")
        extract_to_csv()

        # 2. Initialize Spark
        print("\n=== 2. SPARK SESSION ===")
        spark = get_spark_session("OnlineRetailETL")

        # 3. Read source CSV files
        print("\n=== 3. READ SOURCE DATA ===")
        df_2009 = read_source_file(
            spark, SOURCE_FILES["2009-2010"]
        )
        df_2010 = read_source_file(
            spark, SOURCE_FILES["2010-2011"]
        )

        print(f"2009-2010: {df_2009.count():,} rows")
        print(f"2010-2011: {df_2010.count():,} rows")

        # 4. Cross-sheet deduplication
        print("\n=== 4. DEDUPLICATION ===")
        deduplicated = deduplicate_sheets(df_2009, df_2010)
        deduplicated = deduplicated.persist(
            StorageLevel.MEMORY_AND_DISK
        )
        cached_dataframes.append(deduplicated)

        validate_row_count(
            deduplicated, EXPECTED_ROWS, "Deduplication"
        )

        # 5. Cleaning and type casting
        print("\n=== 5. CLEANING ===")
        cleaned = clean_and_cast(deduplicated)

        # 6. Record classification
        print("\n=== 6. CLASSIFICATION ===")
        classified = classify_records(cleaned)

        # 7. Calendar features
        print("\n=== 7. FEATURE ENGINEERING ===")
        featured = add_time_features(classified)
        featured = featured.persist(
            StorageLevel.MEMORY_AND_DISK
        )
        cached_dataframes.append(featured)

        validate_row_count(
            featured, EXPECTED_ROWS, "Feature engineering"
        )

        # 8. Build dimensions and fact table
        print("\n=== 8. BUILD STAR SCHEMA ===")
        (
            dim_customers,
            dim_products,
            dim_country,
            dim_date,
        ) = build_dimensions(featured)

        fact_transactions = build_fact(featured)

        tables = {
            "fact_transactions": fact_transactions,
            "dim_customers": dim_customers,
            "dim_products": dim_products,
            "dim_country": dim_country,
            "dim_date": dim_date,
        }

        # 9. Save tables to Parquet and verify saved row counts
        print("\n=== 9. WRITE PARQUET TABLES ===")
        saved_counts = write_parquet_tables(
            spark,
            tables,
            OUTPUT_PATH,
        )

        # 10. Final result
        print("\n=== PIPELINE COMPLETED ===")
        for table_name, row_count in saved_counts.items():
            print(f"{table_name}: {row_count:,} rows")

        print(f"\nOutput directory: {OUTPUT_PATH}")

    finally:
        for df in cached_dataframes:
            df.unpersist()

        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    run_pipeline()
