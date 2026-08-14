"""
05_data_quality_report.py
--------------------------
Reads the quarantine table produced by the Silver step and prints a
summary report -- the kind of thing you'd normally pipe into Slack,
email, or a monitoring dashboard in a real pipeline. Exits with a
non-zero status code if the bad-row rate exceeds a threshold, so it can
be used as a CI/orchestration gate (see run_pipeline.sh).

Usage:
    python3 05_data_quality_report.py --quarantine ../data/quarantine/events \
        --silver ../data/silver/events --threshold 0.05
"""

import argparse
import sys

from pyspark.sql import SparkSession


def get_spark(app_name="DataQualityReport"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--quarantine", type=str, default="../data/quarantine/events")
    parser.add_argument("--silver", type=str, default="../data/silver/events")
    parser.add_argument(
        "--threshold",
        type=float,
        default=0.05,
        help="Max allowed fraction of bad rows before this script fails (exit code 1)",
    )
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    quarantine_df = spark.read.parquet(args.quarantine)
    silver_df = spark.read.parquet(args.silver)

    bad_count = quarantine_df.count()
    good_count = silver_df.count()
    total = bad_count + good_count
    bad_rate = bad_count / total if total > 0 else 0.0

    print("=" * 60)
    print("DATA QUALITY REPORT")
    print("=" * 60)
    print(f"Clean rows (Silver):     {good_count}")
    print(f"Quarantined rows:        {bad_count}")
    print(f"Total rows evaluated:    {total}")
    print(f"Bad row rate:            {bad_rate:.2%}")
    print(f"Threshold:               {args.threshold:.2%}")
    print("-" * 60)

    if bad_count > 0:
        print("Breakdown by quarantine reason:")
        quarantine_df.groupBy("quarantine_reason").count().orderBy("count", ascending=False).show(truncate=False)

    print("=" * 60)

    spark.stop()

    if bad_rate > args.threshold:
        print(f"FAILED: bad row rate {bad_rate:.2%} exceeds threshold {args.threshold:.2%}")
        sys.exit(1)
    else:
        print("PASSED: data quality within acceptable threshold.")
        sys.exit(0)


if __name__ == "__main__":
    main()
