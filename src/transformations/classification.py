
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def classify_records(df: DataFrame) -> DataFrame:
    """
    Classifies invoice lines without deleting or modifying source records.

    Record types:
    - cancelled_invoice
    - negative_price_record
    - operational_adjustment
    - zero_price_record
    - standard_sale
    - other_nonstandard_record
    """

    is_cancelled = F.coalesce(
        F.col("Invoice").startswith("C"),
        F.lit(False),
    )

    is_negative_quantity = F.coalesce(
        F.col("Quantity") < 0,
        F.lit(False),
    )

    is_zero_price = F.coalesce(
        F.col("Price") == 0,
        F.lit(False),
    )

    is_negative_price = F.coalesce(
        F.col("Price") < 0,
        F.lit(False),
    )

    is_missing_customer = F.col("Customer ID").isNull()
    is_missing_description = F.col("Description").isNull()

    is_operational_adjustment = (
        ~is_cancelled
        & is_negative_quantity
        & is_zero_price
    )

    is_standard_sale = (
        ~is_cancelled
        & (F.col("Quantity") > 0)
        & (F.col("Price") > 0)
    )

    return (
        df
        .withColumn("is_cancelled_invoice", is_cancelled)
        .withColumn("is_negative_quantity", is_negative_quantity)
        .withColumn("is_zero_price", is_zero_price)
        .withColumn("is_negative_price", is_negative_price)
        .withColumn("is_missing_customer_id", is_missing_customer)
        .withColumn("is_missing_description", is_missing_description)
        .withColumn(
            "record_type",
            F.when(is_cancelled, "cancelled_invoice")
            .when(is_negative_price, "negative_price_record")
            .when(is_operational_adjustment, "operational_adjustment")
            .when(is_zero_price, "zero_price_record")
            .when(is_standard_sale, "standard_sale")
            .otherwise("other_nonstandard_record"),
        )
        .withColumn(
            "line_amount",
            F.col("Quantity") * F.col("Price"),
        )
    )
