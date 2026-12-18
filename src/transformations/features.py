
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def add_time_features(df: DataFrame) -> DataFrame:
    """
    Adds calendar and time attributes to invoice-line records.
    Does not aggregate or remove rows.
    """

    result = (
        df
        .withColumn("invoice_date", F.to_date("InvoiceDate"))
        .withColumn("invoice_year", F.year("InvoiceDate"))
        .withColumn("invoice_quarter", F.quarter("InvoiceDate"))
        .withColumn("invoice_month", F.month("InvoiceDate"))
        .withColumn("invoice_week", F.weekofyear("InvoiceDate"))
        .withColumn("invoice_day", F.dayofmonth("InvoiceDate"))
        .withColumn("invoice_hour", F.hour("InvoiceDate"))
        .withColumn("invoice_weekday", F.dayofweek("InvoiceDate"))
        .withColumn(
            "invoice_weekday_name",
            F.date_format("InvoiceDate", "EEEE"),
        )
        .withColumn(
            "invoice_month_start",
            F.trunc("InvoiceDate", "month"),
        )
        .withColumn(
            "invoice_year_month",
            F.date_format("InvoiceDate", "yyyy-MM"),
        )
        .withColumn(
            "is_weekend",
            F.dayofweek("InvoiceDate").isin(1, 7),
        )
    )

    return result
