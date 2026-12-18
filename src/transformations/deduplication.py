
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql.functions import col, count, row_number


BUSINESS_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer ID",
    "Country",
]


def deduplicate_sheets(
    df_2009: DataFrame,
    df_2010: DataFrame,
) -> DataFrame:
    """
    Remove cross-sheet duplicates while preserving
    the maximum multiplicity of each business record.

    Source metadata is preserved from the selected sheet.
    In case of equal multiplicities, the 2009-2010 sheet wins.
    """

    # Combine both sheets.
    combined = df_2009.unionByName(df_2010)

    # Count occurrences of each business record
    # separately for each source sheet.
    counts = (
        combined
        .groupBy(*BUSINESS_COLUMNS, "source_sheet")
        .agg(count("*").alias("occurrences"))
    )

    # Select the source sheet with the highest multiplicity.
    # In case of a tie, prefer the 2009-2010 sheet.
    window = (
        Window
        .partitionBy(*BUSINESS_COLUMNS)
        .orderBy(
            col("occurrences").desc(),
            col("source_sheet").asc(),
        )
    )

    selected = (
        counts
        .withColumn("rank", row_number().over(window))
        .filter(col("rank") == 1)
        .drop("rank")
    )

    # Join using null-safe equality because some business
    # columns (e.g. Description, Customer ID) contain NULLs.
    original = combined.alias("original")
    chosen = selected.alias("chosen")

    join_condition = reduce(
        lambda a, b: a & b,
        [
            col(f"original.{c}").eqNullSafe(col(f"chosen.{c}"))
            for c in BUSINESS_COLUMNS
        ] + [
            col("original.source_sheet")
            == col("chosen.source_sheet")
        ],
    )

    result = (
        original
        .join(chosen, join_condition, "inner")
        .select("original.*")
    )

    return result
