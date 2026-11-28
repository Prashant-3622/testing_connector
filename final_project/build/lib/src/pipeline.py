from pyspark.sql import SparkSession

from .reader import read_csv
from .null_check import check_nulls
from .duplicate_check import check_duplicates
from .loader import load_outputs


def run_pipeline(
    input_path: str,
    output_path: str
) -> None:

    spark = (
        SparkSession.builder
        .appName("Customer-Data-Quality")
        .master("local[*]")
        .getOrCreate()
    )

    try:
        # 1. Read input data
        df = read_csv(spark, input_path)

        # 2. Check required fields
        null_valid_df, null_rejected_df = check_nulls(
            df,
            required_columns=["customer_id", "name"]
        )

        # 3. Check duplicate customer IDs
        valid_df, duplicate_rejected_df = check_duplicates(
            null_valid_df,
            key_column="customer_id"
        )

        # 4. Load valid and rejected records
        load_outputs(
            valid_df=valid_df,
            null_df=null_rejected_df,
            duplicate_df=duplicate_rejected_df,
            output_path=output_path
        )

        print("Data quality pipeline completed successfully.")

    finally:
        spark.stop()