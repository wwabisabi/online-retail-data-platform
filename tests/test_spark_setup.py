
def test_spark_session(spark):
    assert spark.version
    assert spark.sparkContext.master == "local[*]"


def test_dataframe_creation(spark):
    data = [
        (1, "Laptop", 1200.50),
        (2, "Mouse", 25.99),
        (3, "Keyboard", 75.00),
    ]
    columns = ["id", "product", "price"]

    df = spark.createDataFrame(data, columns)

    assert df.count() == 3
    assert df.columns == columns


def test_parquet_write_and_read(spark, tmp_path):
    data = [
        (1, "Laptop", 1200.50),
        (2, "Mouse", 25.99),
        (3, "Keyboard", 75.00),
    ]
    columns = ["id", "product", "price"]

    df = spark.createDataFrame(data, columns)
    output_path = str(tmp_path / "spark_test")

    df.write.mode("overwrite").parquet(output_path)
    result = spark.read.parquet(output_path)

    assert result.count() == 3
    assert result.columns == columns
    assert {
        row["product"] for row in result.collect()
    } == {"Laptop", "Mouse", "Keyboard"}
