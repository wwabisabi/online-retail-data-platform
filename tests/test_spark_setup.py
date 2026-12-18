from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("OnlineRetailTest")
    .master("local[*]")
    .getOrCreate()
)

data = [
    (1, "Laptop", 1200.50),
    (2, "Mouse", 25.99),
    (3, "Keyboard", 75.00),
]

columns = ["id", "product", "price"]

df = spark.createDataFrame(data, columns)

# Записываем DataFrame в Parquet
output_path = "data/interim/spark_test"

df.write.mode("overwrite").parquet(output_path)

print("DataFrame сохранён в Parquet")

# Читаем Parquet обратно
df_parquet = spark.read.parquet(output_path)

print("Прочитанный DataFrame:")
df_parquet.show()

print("Схема Parquet:")
df_parquet.printSchema()

# Проверяем количество строк
assert df_parquet.count() == 3

print("Проверка пройдена: количество строк совпадает")

spark.stop()