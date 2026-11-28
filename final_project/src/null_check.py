
from typing import List, Tuple
from pyspark.sql import DataFrame
from pyspark.sql.functions import col


def check_nulls(
    df: DataFrame,
    required_columns: List[str]
) -> Tuple[DataFrame, DataFrame]:

    null_condition = None

    for column_name in required_columns:
        condition = col(column_name).isNull() | (col(column_name) == "")

        if null_condition is None:
            null_condition = condition
        else:
            null_condition = null_condition | condition

    null_df = df.filter(null_condition)
    valid_df = df.filter(~null_condition)

    print(f"Rows rejected for nulls: {null_df.count()}")
    print(f"Rows passing null check: {valid_df.count()}")

    return valid_df, null_df