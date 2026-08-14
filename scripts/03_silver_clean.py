"""
03_silver_clean.py
-------------------
SILVER layer: clean, validate, and standardize the Bronze data.

Responsibilities:
    1. Cast columns to proper types (timestamps, floats).
    2. Drop exact duplicate events (simulates upstream retry duplicates).
    3. Quarantine "bad" rows instead of silently dropping them:
         - null/empty user_id
         - unparseable event_ts
       These get written to a separate quarantine table so a data
       engineer (or downstream consumer) can inspect and decide what to
       do, rather than losing data silently. This is the "customer
       focus / troubleshooting" behavior the JD calls out.
    4. Write the clean rows to the Silver table.

Usage:
    python3 03_silver_clean.py --input ../data/bronze/events --output ../data/silver/events \
        --quarantine ../data/quarantine/events
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def get_spark(app_name="SilverClean"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=str, default="../data/bronze/events")
    parser.add_argument("--output", type=str, default="../data/silver/events")
    parser.add_argument("--quarantine", type=str, default="../data/quarantine/events")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading Bronze table from {args.input}")
    df = spark.read.parquet(args.input)
    bronze_count = df.count()
    print(f"Bronze row count: {bronze_count}")

    # --- Step 1: drop exact duplicates (same event_id + same payload) ---
    df_deduped = df.dropDuplicates(["event_id"])
    deduped_count = df_deduped.count()
    dup_dropped = bronze_count - deduped_count
    print(f"Dropped {dup_dropped} duplicate rows (by event_id).")

    # --- Step 2: type casting ---
    df_typed = (
        df_deduped.withColumn("revenue", F.col("revenue").cast(DoubleType()))
        .withColumn(
            "event_ts_parsed",
            F.to_timestamp("event_ts", "yyyy-MM-dd HH:mm:ss"),
        )
    )

    # --- Step 3: identify bad rows ---
    is_bad_user = (F.col("user_id").isNull()) | (F.trim(F.col("user_id")) == "")
    is_bad_ts = F.col("event_ts_parsed").isNull()
    is_bad = is_bad_user | is_bad_ts

    df_quarantine = (
        df_typed.filter(is_bad)
        .withColumn(
            "quarantine_reason",
            F.when(is_bad_user & is_bad_ts, F.lit("null_user_id AND bad_timestamp"))
            .when(is_bad_user, F.lit("null_user_id"))
            .otherwise(F.lit("bad_timestamp")),
        )
    )
    quarantine_count = df_quarantine.count()

    df_clean = (
        df_typed.filter(~is_bad)
        .drop("event_ts")
        .withColumnRenamed("event_ts_parsed", "event_ts")
        .drop("_source_file")
    )
    clean_count = df_clean.count()

    print(f"Quarantined {quarantine_count} bad rows.")
    print(f"Clean Silver rows: {clean_count}")

    # sanity check: everything should be accounted for
    assert clean_count + quarantine_count == deduped_count, "Row counts don't reconcile!"

    print(f"Writing Silver table to {args.output}")
    df_clean.write.mode("overwrite").format("parquet").save(args.output)

    print(f"Writing quarantine table to {args.quarantine}")
    df_quarantine.write.mode("overwrite").format("parquet").save(args.quarantine)

    print("Silver clean complete.")
    print(
        f"Summary: bronze={bronze_count} | dupes_dropped={dup_dropped} | "
        f"quarantined={quarantine_count} | clean={clean_count}"
    )

    spark.stop()


if __name__ == "__main__":
    main()
