"""
04_gold_metrics.py
-------------------
GOLD layer: turn clean Silver data into business-ready aggregate tables.

Produces three Gold tables, each answering a real marketing-analytics
question (the kind of thing Epsilon's PeopleCloud platform would surface
to a client):

    1. user_engagement_scores  - per-user activity summary + simple score
    2. campaign_performance    - per-campaign funnel metrics + revenue
    3. channel_daily_summary   - daily event volume per channel (trend view)

Usage:
    python3 04_gold_metrics.py --input ../data/silver/events --output-dir ../data/gold
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_spark(app_name="GoldMetrics"):
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )


def build_user_engagement_scores(df):
    """One row per user: counts of each event type + a simple weighted engagement score."""
    pivoted = (
        df.groupBy("user_id")
        .pivot("event_type", ["email_open", "email_click", "ad_click", "page_view", "purchase"])
        .count()
        .na.fill(0)
    )

    revenue = df.groupBy("user_id").agg(F.sum("revenue").alias("total_revenue"))

    result = pivoted.join(revenue, on="user_id", how="left").na.fill(0)

    # simple, transparent weighting -- purchases and clicks matter more than passive opens
    result = result.withColumn(
        "engagement_score",
        F.col("email_open") * 1
        + F.col("email_click") * 3
        + F.col("ad_click") * 3
        + F.col("page_view") * 2
        + F.col("purchase") * 10,
    )

    return result.orderBy(F.desc("engagement_score"))


def build_campaign_performance(df):
    """Per-campaign funnel: opens -> clicks -> purchases, plus revenue and a simple CTR."""
    agg = df.groupBy("campaign_id").agg(
        F.count(F.when(F.col("event_type") == "email_open", 1)).alias("opens"),
        F.count(F.when(F.col("event_type") == "email_click", 1)).alias("email_clicks"),
        F.count(F.when(F.col("event_type") == "ad_click", 1)).alias("ad_clicks"),
        F.count(F.when(F.col("event_type") == "purchase", 1)).alias("purchases"),
        F.sum("revenue").alias("total_revenue"),
        F.countDistinct("user_id").alias("unique_users"),
    )

    agg = agg.withColumn(
        "click_through_rate",
        F.round(
            F.when(F.col("opens") > 0, (F.col("email_clicks") + F.col("ad_clicks")) / F.col("opens")).otherwise(0.0),
            4,
        ),
    ).withColumn(
        "conversion_rate",
        F.round(
            F.when(F.col("unique_users") > 0, F.col("purchases") / F.col("unique_users")).otherwise(0.0),
            4,
        ),
    )

    return agg.orderBy(F.desc("total_revenue"))


def build_channel_daily_summary(df):
    """Daily event volume broken down by channel -- a trend/monitoring view."""
    with_date = df.withColumn("event_date", F.to_date("event_ts"))
    agg = (
        with_date.groupBy("event_date", "channel")
        .agg(F.count("*").alias("event_count"), F.sum("revenue").alias("revenue"))
        .orderBy("event_date", "channel")
    )
    return agg


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", type=str, default="../data/silver/events")
    parser.add_argument("--output-dir", type=str, default="../data/gold")
    args = parser.parse_args()

    spark = get_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"Reading Silver table from {args.input}")
    df = spark.read.parquet(args.input)
    print(f"Silver row count: {df.count()}")

    print("Building user_engagement_scores...")
    user_scores = build_user_engagement_scores(df)
    out1 = f"{args.output_dir}/user_engagement_scores"
    user_scores.write.mode("overwrite").format("parquet").save(out1)
    print(f"  -> wrote {user_scores.count()} rows to {out1}")

    print("Building campaign_performance...")
    campaign_perf = build_campaign_performance(df)
    out2 = f"{args.output_dir}/campaign_performance"
    campaign_perf.write.mode("overwrite").format("parquet").save(out2)
    print(f"  -> wrote {campaign_perf.count()} rows to {out2}")

    print("Building channel_daily_summary...")
    channel_summary = build_channel_daily_summary(df)
    out3 = f"{args.output_dir}/channel_daily_summary"
    channel_summary.write.mode("overwrite").format("parquet").save(out3)
    print(f"  -> wrote {channel_summary.count()} rows to {out3}")

    print("\nTop 5 users by engagement score:")
    user_scores.show(5, truncate=False)

    print("Top 5 campaigns by revenue:")
    campaign_perf.show(5, truncate=False)

    print("Gold layer complete.")
    spark.stop()


if __name__ == "__main__":
    main()
