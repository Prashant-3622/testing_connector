
from typing import Tuple

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, monotonically_increasing_id, row_number
from pyspark.sql.window import Window


def check_duplicates(
    df: DataFrame,
    key_column: str
) -> Tuple[DataFrame, DataFrame]:

    df_with_order = df.withColumn(
        "_row_order",
        monotonically_increasing_id()
    )

    window_spec = Window.partitionBy(key_column).orderBy(
        col("_row_order")
    )

    ranked_df = df_with_order.withColumn(
        "_row_number",
        row_number().over(window_spec)
    )

    valid_df = (
        ranked_df
        .filter(col("_row_number") == 1)
        .drop("_row_order", "_row_number")
    )

    duplicate_df = (
        ranked_df
        .filter(col("_row_number") > 1)
        .drop("_row_order", "_row_number")
    )

    print(f"Duplicate rows rejected: {duplicate_df.count()}")
    print(f"Rows passing duplicate check: {valid_df.count()}")

    return valid_df, duplicate_df
