"""Profile the raw landing zone before building the curated layer.

The data model rests on four facts that have not yet been checked against
the data itself. This script prints one table for each:

1. Which production types and measures exist, and in how many zones.
2. How many intervals each zone has per day, and over which dates.
   This shows the date each dataset switched to 15 minutes, per zone.
3. How many value cells are null and how many are NaN.
4. How many delivery days each dataset holds, and whether its key is unique.

Usage (from the repository root):
    uv run python scripts/check_raw_with_spark.py data/raw
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Dataset -> its value column, and the columns that identify one row.
DATASETS = {
    "day_ahead_prices": ("price_eur_mwh", ["zone", "ts_utc"]),
    "actual_load": ("load_mw", ["zone", "ts_utc"]),
    "actual_generation": (
        "value_mw",
        ["zone", "ts_utc", "production_type", "measure"],
    ),
}


def main():
    source = sys.argv[1]
    spark = (
        SparkSession.builder.appName("check_raw")
        # Print timestamps in UTC, as they are stored.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    frames = {name: spark.read.parquet(f"{source}/{name}") for name in DATASETS}

    print("\n=== 1. Production types and measures ===")
    (
        frames["actual_generation"]
        .groupBy("production_type", "measure")
        .agg(
            F.countDistinct("zone").alias("zones"),
            F.min("delivery_date").alias("first_day"),
            F.max("delivery_date").alias("last_day"),
        )
        .orderBy("production_type", "measure")
        .show(100, truncate=False)
    )

    print("\n=== 2. Intervals per day, by zone ===")
    for name, frame in frames.items():
        print(f"\n--- {name} ---")
        per_day = frame.groupBy("zone", "delivery_date").agg(
            F.countDistinct("ts_utc").alias("intervals")
        )
        (
            per_day.groupBy("zone", "intervals")
            .agg(
                F.count("*").alias("days"),
                F.min("delivery_date").alias("first_day"),
                F.max("delivery_date").alias("last_day"),
            )
            .orderBy("zone", "first_day")
            .show(200, truncate=False)
        )

    print("\n=== 3. Null and NaN value cells ===")
    for name, (column, _) in DATASETS.items():
        print(f"\n--- {name} ---")
        frames[name].agg(
            F.count("*").alias("rows"),
            F.sum(F.col(column).isNull().cast("int")).alias("nulls"),
            F.sum(F.isnan(column).cast("int")).alias("nans"),
        ).show()

    print("\n=== 4. Days held and key uniqueness ===")
    for name, (_, key) in DATASETS.items():
        frame = frames[name]
        days = frame.select("delivery_date").distinct().count()
        rows = frame.count()
        distinct_keys = frame.select(key).distinct().count()
        print(f"{name}: {days} days, {rows} rows, {distinct_keys} distinct keys")

    spark.stop()


if __name__ == "__main__":
    main()