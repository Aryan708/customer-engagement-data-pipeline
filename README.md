# Customer Engagement Data Pipeline

A small but complete data engineering portfolio project: an end-to-end
batch pipeline that ingests raw marketing/engagement events (email
opens, ad clicks, page views, purchases) and turns them into clean,
business-ready analytics tables — built with **PySpark**, orchestrated
with **Shell scripting**, and designed to map onto the kind of stack a
marketing-tech company like Epsilon uses (Hadoop/Spark ecosystem,
Databricks-style medallion architecture, AWS).

## Why this project

This was built specifically to demonstrate the skills listed in a
Data Engineering job description at Epsilon:

| JD requirement | Where it shows up here |
|---|---|
| Hands-on Shell Scripting | `run_pipeline.sh` — full orchestration, logging, error handling |
| Python / PySpark | All 5 pipeline scripts |
| Massive datasets | Synthetic generator scales to millions of rows |
| Hadoop ecosystem / Databricks | Medallion architecture (Bronze/Silver/Gold), Parquet storage — same pattern used in Databricks and Hive |
| AWS | See "Cloud deployment notes" below for how this maps to S3 |
| Customer focus / troubleshooting | Quarantine table + automated Data Quality report and gate |
| Efficient, maintainable, automated code | Modular scripts, single orchestration entrypoint, structured logging |

## Architecture

```
Raw CSV (synthetic)
      │
      ▼
┌─────────────┐   as-is, +ingest metadata
│   BRONZE    │   (schema-on-read, string types)
└─────────────┘
      │
      ▼
┌─────────────┐   dedup, type casting, validation
│   SILVER    │───────► QUARANTINE (bad rows: null user_id, bad timestamps)
└─────────────┘
      │
      ▼
┌─────────────┐   business aggregates
│    GOLD     │
└─────────────┘
      │
      ├── user_engagement_scores   (per-user activity + weighted score)
      ├── campaign_performance     (funnel metrics, CTR, conversion, revenue)
      └── channel_daily_summary    (daily volume/revenue trend by channel)
```

**Design choice — why quarantine instead of dropping bad rows:**
In a real pipeline, silently dropping bad data hides problems from
upstream teams and can silently under-report metrics. Instead, bad rows
are written to a separate quarantine table with a reason code, and a
`05_data_quality_report.py` step reports on them and can **fail the
pipeline** if the bad-row rate crosses a threshold — a simple version of
a data quality gate you'd see in a production pipeline.

## Project structure

```
epsilon-de-project/
├── run_pipeline.sh              # orchestrates the whole pipeline
├── requirements.txt
├── scripts/
│   ├── 01_generate_data.py      # synthetic raw data generator
│   ├── 02_bronze_ingest.py      # Bronze: raw landing zone
│   ├── 03_silver_clean.py       # Silver: clean, dedupe, quarantine
│   ├── 04_gold_metrics.py       # Gold: business aggregate tables
│   └── 05_data_quality_report.py# DQ report + pass/fail gate
├── data/
│   ├── raw/                     # generated CSV
│   ├── bronze/                  # raw parquet + ingest metadata
│   ├── silver/                  # cleaned parquet
│   ├── quarantine/              # rejected rows + reason
│   └── gold/                    # final aggregate tables
└── logs/                        # timestamped run logs
```

## How to run it

### 1. Install dependencies
```bash
pip install -r requirements.txt
```
Requires Java (PySpark needs a JVM). Check with `java -version` — if
missing, install OpenJDK 11 or 17.

### 2. Run the full pipeline
```bash
./run_pipeline.sh
```

Optional flags:
```bash
./run_pipeline.sh --rows 1000000        # generate 1M rows instead of default 200K
./run_pipeline.sh --skip-generate        # reuse existing data/raw/events.csv
./run_pipeline.sh --dq-threshold 0.02    # stricter data quality gate
```

Each run produces a timestamped log at `logs/pipeline_<timestamp>.log`.

### 3. Inspect the results
```python
import pyspark.sql
spark = pyspark.sql.SparkSession.builder.master("local[*]").getOrCreate()
spark.read.parquet("data/gold/campaign_performance").show()
spark.read.parquet("data/gold/user_engagement_scores").orderBy("engagement_score", ascending=False).show()
spark.read.parquet("data/quarantine/events").groupBy("quarantine_reason").count().show()
```

## Cloud deployment notes (AWS)

This was built to run locally, but it's structured to map directly onto
AWS with minimal changes:

- Replace local paths (`../data/bronze`, etc.) with **S3 paths**
  (`s3a://your-bucket/bronze/events`) — Spark reads/writes S3 natively.
- Run the Spark jobs on **EMR** or **Databricks on AWS** instead of
  `local[*]`.
- Trigger `run_pipeline.sh` from **cron** for a simple scheduler, or
  wrap each step as a task in **Airflow / AWS Step Functions** for
  production-grade orchestration, retries, and alerting.
- Land the raw CSV in an S3 landing bucket via **AWS Glue** or a simple
  upload, and use **Glue Data Catalog** so the Gold tables are queryable
  from **Athena** or **Databricks SQL** without extra work.

## What I'd improve with more time

- Swap Parquet for **Delta Lake** to get ACID transactions, time travel,
  and `MERGE INTO` for true incremental/upsert loads instead of
  overwrite-each-run.
- Add incremental processing (only process new raw files) instead of
  full reprocessing each run.
- Add unit tests for the transformation logic using `pytest` +
  `chispa` (PySpark DataFrame testing library).
- Add schema validation on ingest (e.g., with a JSON schema or
  Great Expectations) instead of just null/timestamp checks.
- Partition Gold tables by date for better query performance at scale.

## Sample output

**Top campaign by revenue** (from a 100K-row test run):

| campaign_id | opens | purchases | total_revenue | click_through_rate | conversion_rate |
|---|---|---|---|---|---|
| CMP-015 | 776 | 836 | $215,557.27 | 1.98 | 0.23 |

**Data quality report** (same run):
```
Clean rows (Silver):     98,505
Quarantined rows:        1,495
Bad row rate:            1.49%   (threshold: 5.00%  →  PASSED)
```
