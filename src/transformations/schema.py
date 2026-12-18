
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
    DecimalType,
    LongType,
)

SOURCE_SCHEMA = StructType([
    StructField("Invoice", StringType(), True),
    StructField("StockCode", StringType(), True),
    StructField("Description", StringType(), True),
    StructField("Quantity", IntegerType(), True),
    StructField("InvoiceDate", TimestampType(), True),
    StructField("Price", DecimalType(12, 4), True),
    StructField("Customer ID", LongType(), True),
    StructField("Country", StringType(), True),
    StructField("source_sheet", StringType(), True),
    StructField("source_row", IntegerType(), True),
])
