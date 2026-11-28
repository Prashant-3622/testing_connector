from pyspark.sql import DataFrame, SparkSession


def read_csv(spark: SparkSession, input_path: str) -> DataFrame:
    """Read a CSV file with a header."""

    print(f"Reading input file: {input_path}")

    df = (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(input_path)
    )

    print(f"Input record count: {df.count()}")

    return df