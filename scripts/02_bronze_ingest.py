"""
02_bronze_ingest.py
--------------------
BRONZE layer: land the raw data as-is, with minimal changes.

The only job of Bronze is to preserve a faithful, queryable copy of the
source data (schema mostly as strings) plus metadata about when/how it
was ingested. We do NOT clean or drop anything here -- that happens in
Silver. This mirrors how real lakehouse pipelines separate "raw capture"
from "cleaned data" so you can always replay/debug from the source.

Usage:
    python3 02_bronze_ingest.py --input ../data/raw/events.csv --output ../data/bronze/events
"""

import argparse
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_spark(app_name="BronzeIngest"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=str, default="../data/raw/events.csv")
    parser.add_argument("--output", type=str, default="../data/bronze/events")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading raw CSV from {args.input}")
    df = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # keep everything as string in Bronze on purpose
        .csv(args.input)
    )

    raw_count = df.count()
    print(f"Read {raw_count} raw rows.")

    # Add ingestion metadata -- standard Bronze practice so you know provenance later
    df_bronze = (
        df.withColumn("_ingest_ts", F.lit(datetime.utcnow().isoformat()))
        .withColumn("_source_file", F.lit(args.input))
    )

    print(f"Writing Bronze table to {args.output}")
    (
        df_bronze.write.mode("overwrite")
        .format("parquet")
        .save(args.output)
    )

    print(f"Bronze ingest complete. {raw_count} rows written.")

    spark.stop()


if __name__ == "__main__":
    main()
