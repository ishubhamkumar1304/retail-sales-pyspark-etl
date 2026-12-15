"""Entry point for an Azure Databricks Python script task."""
import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from pipeline import run


def volume_path(value):
    path = Path(value)
    if path.parts[:2] != ("/", "Volumes") or len(path.parts) < 6 or ".." in path.parts:
        raise argparse.ArgumentTypeError("Use /Volumes/<catalog>/<schema>/<volume>/<path>")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--orders", required=True, type=volume_path)
    parser.add_argument("--products", required=True, type=volume_path)
    parser.add_argument("--output", required=True, type=volume_path)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    print(run(spark, args.orders, args.products, args.output, volume_mode=True), flush=True)


if __name__ == "__main__":
    main()
