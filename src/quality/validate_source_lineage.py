
from pathlib import Path

from src.utils.spark_session import get_spark_session
from src.extraction.read_csv_spark import read_source_file
from src.transformations.deduplication import deduplicate_sheets


PROJECT_ROOT = Path(__file__).resolve().parents[2]

FACT_PATH = PROJECT_ROOT / "data/processed/star_schema/fact_transactions"

SOURCE_FILES = {
    "2009-2010": "year_2009_2010.csv",
    "2010-2011": "year_2010_2011.csv",
}

EXPECTED_ROWS = 1_044_848

LINEAGE_COLUMNS = ["source_sheet", "source_row"]


def main():
    spark = get_spark_session("SourceLineageValidation")
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("1. Reading source CSV files")

        df_2009 = read_source_file(
            spark, SOURCE_FILES["2009-2010"]
        )
        df_2010 = read_source_file(
            spark, SOURCE_FILES["2010-2011"]
        )

        print("2. Applying cross-sheet deduplication")

        expected = deduplicate_sheets(
            df_2009, df_2010
        ).select(*LINEAGE_COLUMNS)

        actual = (
            spark.read.parquet(str(FACT_PATH))
            .select(*LINEAGE_COLUMNS)
        )

        expected_count = expected.count()
        actual_count = actual.count()

        print(f"Expected source rows: {expected_count:,}")
        print(f"Fact source rows:     {actual_count:,}")

        if expected_count != EXPECTED_ROWS:
            raise ValueError(
                f"Unexpected deduplicated source count: "
                f"{expected_count:,}"
            )

        if actual_count != expected_count:
            raise ValueError(
                "Source row count mismatch between "
                "deduplicated input and fact table"
            )

        print("\n3. Checking source row uniqueness")

        duplicate_expected = (
            expected.groupBy(*LINEAGE_COLUMNS)
            .count()
            .filter("count > 1")
            .limit(1)
            .count()
        )

        duplicate_actual = (
            actual.groupBy(*LINEAGE_COLUMNS)
            .count()
            .filter("count > 1")
            .limit(1)
            .count()
        )

        if duplicate_expected or duplicate_actual:
            raise ValueError(
                "Duplicate source row identifiers found"
            )

        print("Source identifiers are unique — OK")

        print("\n4. Comparing source lineage")

        missing_in_fact = expected.exceptAll(actual).count()
        extra_in_fact = actual.exceptAll(expected).count()

        if missing_in_fact or extra_in_fact:
            raise ValueError(
                f"Lineage mismatch: "
                f"missing={missing_in_fact:,}, "
                f"extra={extra_in_fact:,}"
            )

        print("No missing source rows — OK")
        print("No unexpected fact rows — OK")

        print("\n5. Source distribution")

        expected.groupBy("source_sheet").count().show()
        actual.groupBy("source_sheet").count().show()

        print(
            "\nSUCCESS: Source lineage is fully preserved."
        )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
