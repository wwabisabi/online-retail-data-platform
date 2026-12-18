
from pyspark.sql import functions as F
from src.utils.spark_session import get_spark_session

spark = get_spark_session("ProjectAudit")

featured = spark.read.parquet("data/interim/featured")
fact = spark.read.parquet(
    "data/processed/star_schema/fact_transactions"
)
customers = spark.read.parquet(
    "data/processed/star_schema/dim_customers"
)
products = spark.read.parquet(
    "data/processed/star_schema/dim_products"
)
countries = spark.read.parquet(
    "data/processed/star_schema/dim_country"
)
dates = spark.read.parquet(
    "data/processed/star_schema/dim_date"
)

print("\n========== 1. RECORD TYPES ==========")
featured.groupBy("record_type").count().orderBy(
    F.desc("count")
).show(truncate=False)

print("\n========== 2. NULL VALUES IN FEATURED ==========")
featured.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in featured.columns
]).show(truncate=False)

print("\n========== 3. ANOMALIES ==========")
featured.select(
    F.count(F.when(F.col("is_cancelled_invoice"), 1)).alias("cancelled_rows"),
    F.count(F.when(F.col("is_negative_quantity"), 1)).alias("negative_quantity_rows"),
    F.count(F.when(F.col("is_zero_price"), 1)).alias("zero_price_rows"),
    F.count(F.when(F.col("is_negative_price"), 1)).alias("negative_price_rows"),
    F.count(F.when(F.col("is_missing_customer_id"), 1)).alias("missing_customer_rows"),
    F.count(F.when(F.col("is_missing_description"), 1)).alias("missing_description_rows"),
).show()

print("\n========== 4. DIMENSION KEY UNIQUENESS ==========")
for name, df, key in [
    ("customers", customers, "customer_id"),
    ("products", products, "stock_code"),
    ("countries", countries, "country"),
    ("dates", dates, "date_key"),
]:
    total = df.count()
    unique = df.select(key).distinct().count()
    print(f"{name}: rows={total:,}, unique_keys={unique:,}, duplicates={total - unique:,}")

print("\n========== 5. FACT FOREIGN KEYS ==========")
checks = [
    ("customer_id", customers, "customer_id"),
    ("stock_code", products, "stock_code"),
    ("country", countries, "country"),
    ("date_key", dates, "date_key"),
]

for fact_key, dimension, dim_key in checks:
    fact_values = (
        fact.select(fact_key)
        .filter(F.col(fact_key).isNotNull())
        .distinct()
    )
    dim_values = dimension.select(dim_key).distinct()

    missing = fact_values.join(
        dim_values,
        fact_values[fact_key] == dim_values[dim_key],
        "left_anti"
    ).count()

    print(f"{fact_key}: unmatched distinct keys = {missing:,}")

spark.stop()
