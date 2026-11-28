
from pyspark.sql import DataFrame


def load_csv(df: DataFrame, output_path: str) -> None:
    """Write a DataFrame to a CSV output directory."""

    (
        df.write
        .mode("overwrite")
        .option("header", "true")
        .csv(output_path)
    )

    print(f"Data written to: {output_path}")


def load_outputs(
    valid_df: DataFrame,
    null_df: DataFrame,
    duplicate_df: DataFrame,
    output_path: str
) -> None:
    """Write valid and rejected records to separate directories."""

    load_csv(valid_df, f"{output_path}/valid")
    load_csv(null_df, f"{output_path}/rejected_nulls")
    load_csv(duplicate_df, f"{output_path}/rejected_duplicates")