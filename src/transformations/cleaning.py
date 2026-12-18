
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


TEXT_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Country",
    "source_sheet",
]


def clean_and_cast(df: DataFrame) -> DataFrame:
    """
    Normalize empty text values and cast source columns
    to the target data types without dropping records.
    """

    rows_before = df.count()

    result = df

    # Normalize empty and whitespace-only strings.
    for column in TEXT_COLUMNS:
        if column in result.columns:
            result = result.withColumn(
                column,
                F.when(
                    F.trim(F.col(column)) == "",
                    F.lit(None)
                ).otherwise(F.trim(F.col(column)))
            )

    # Cast columns to the target schema.
    result = (
        result
        .withColumn("Invoice", F.col("Invoice").cast("string"))
        .withColumn("StockCode", F.col("StockCode").cast("string"))
        .withColumn("Quantity", F.col("Quantity").cast("int"))
        .withColumn("InvoiceDate", F.col("InvoiceDate").cast("timestamp"))
        .withColumn("Price", F.col("Price").cast("decimal(12,4)"))
        .withColumn("Customer ID", F.col("Customer ID").cast("long"))
        .withColumn("Country", F.col("Country").cast("string"))
    )

    # Validate that casting did not introduce new NULL values
    # in previously populated fields.
    source_columns = [
        "Invoice",
        "StockCode",
        "Quantity",
        "InvoiceDate",
        "Price",
        "Country",
    ]

    for column in source_columns:
        invalid_count = (
            result
            .filter(F.col(column).isNull())
            .count()
        )

        if invalid_count > 0:
            raise ValueError(
                f"Unexpected NULL values in required column "
                f"'{column}': {invalid_count}"
            )

    rows_after = result.count()

    if rows_before != rows_after:
        raise ValueError(
            f"Row count changed during cleaning: "
            f"{rows_before} -> {rows_after}"
        )

    print(f"Rows before cleaning: {rows_before:,}")
    print(f"Rows after cleaning: {rows_after:,}")

    return result
