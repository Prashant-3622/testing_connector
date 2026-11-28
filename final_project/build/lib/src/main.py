import argparse

from src.pipeline import run_pipeline


def main():
    parser = argparse.ArgumentParser(
        description="PySpark data quality pipeline"
    )

    parser.add_argument(
        "--input",
        required=True,
        help="Input CSV file path"
    )

    parser.add_argument(
        "--output",
        required=True,
        help="Output directory path"
    )

    args = parser.parse_args()

    run_pipeline(
        input_path=args.input,
        output_path=args.output
    )


if __name__ == "__main__":
    main()