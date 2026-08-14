"""
01_generate_data.py
--------------------
Generates a synthetic "marketing engagement" dataset that mimics the kind
of raw event data a company like Epsilon would ingest: email opens, ad
clicks, and purchase events tied to users and campaigns.

This intentionally injects some messiness (nulls, duplicates, bad
timestamps) so the pipeline has real data-quality problems to solve,
which is the whole point of the exercise.

Usage:
    python3 01_generate_data.py --rows 500000 --out ../data/raw/events.csv
"""

import argparse
import csv
import random
from datetime import datetime, timedelta

from faker import Faker

fake = Faker()
Faker.seed(42)
random.seed(42)

EVENT_TYPES = ["email_open", "email_click", "ad_click", "page_view", "purchase"]
CAMPAIGNS = [f"CMP-{i:03d}" for i in range(1, 26)]
CHANNELS = ["email", "display_ad", "social", "search", "direct"]


def random_timestamp(start_days_ago=90):
    """Random timestamp within the last N days, with a small % of garbage values."""
    if random.random() < 0.01:  # 1% bad timestamps -> data quality test case
        return random.choice(["", "not_a_date", "0000-00-00"])
    delta = timedelta(
        days=random.randint(0, start_days_ago),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
    )
    ts = datetime.now() - delta
    return ts.strftime("%Y-%m-%d %H:%M:%S")


def generate_users(n_users):
    """Pre-generate a pool of users so events repeat realistically across users."""
    users = []
    for i in range(n_users):
        users.append(
            {
                "user_id": f"U{i:07d}",
                "email": fake.email(),
                "signup_country": fake.country_code(),
            }
        )
    return users


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=500_000, help="Number of event rows to generate")
    parser.add_argument("--users", type=int, default=25_000, help="Number of distinct users")
    parser.add_argument("--out", type=str, default="../data/raw/events.csv", help="Output CSV path")
    parser.add_argument("--dup-rate", type=float, default=0.02, help="Fraction of rows to duplicate")
    parser.add_argument("--null-user-rate", type=float, default=0.005, help="Fraction of rows with null user_id")
    args = parser.parse_args()

    print(f"Generating {args.users} synthetic users...")
    users = generate_users(args.users)

    fieldnames = [
        "event_id",
        "user_id",
        "email",
        "event_type",
        "campaign_id",
        "channel",
        "revenue",
        "event_ts",
    ]

    rows_written = 0
    duplicate_pool = []

    print(f"Generating {args.rows} events -> {args.out}")
    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        for i in range(args.rows):
            user = random.choice(users)
            event_type = random.choice(EVENT_TYPES)

            row = {
                "event_id": f"E{i:08d}",
                "user_id": user["user_id"] if random.random() > args.null_user_rate else "",
                "email": user["email"],
                "event_type": event_type,
                "campaign_id": random.choice(CAMPAIGNS),
                "channel": random.choice(CHANNELS),
                "revenue": round(random.uniform(5, 500), 2) if event_type == "purchase" else 0.0,
                "event_ts": random_timestamp(),
            }
            writer.writerow(row)
            rows_written += 1

            # occasionally stash a row to duplicate later (simulates upstream retries)
            if random.random() < args.dup_rate:
                duplicate_pool.append(dict(row))

        # write duplicate rows to simulate real-world duplicate events
        for row in duplicate_pool:
            writer.writerow(row)
            rows_written += 1

    print(f"Done. Wrote {rows_written} rows (including {len(duplicate_pool)} intentional duplicates).")


if __name__ == "__main__":
    main()
