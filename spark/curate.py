"""Compact the raw landing zone into one parquet file per dataset and month.

The ingestion step writes one file per dataset and delivery day, because a
day is the unit ENTSO-E publishes and the unit a re-run overwrites. That
layout suits writing, not reading. This job rewrites each dataset as one
file per delivery month.

It changes how the data is stored, never what it means: no joins, no
filling, no categories. Those belong to dbt.

The output is rebuilt in full on every run.

Usage (from the repository root):
    uv run python spark/curate.py data/raw data/curated
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# The output contract: for each dataset, its columns and their types, in
# output order. delivery_date is not inside the raw files; Spark reads it
# from the folder names (delivery_date=YYYY-MM-DD).
SCHEMAS = {
    "day_ahead_prices": {
        "ts_utc": "timestamp",
        "zone": "string",
        "price_eur_mwh": "double",
        "delivery_date": "date",
    },
    "actual_load": {
        "ts_utc": "timestamp",
        "zone": "string",
        "load_mw": "double",
        "delivery_date": "date",
    },
    "actual_generation": {
        "ts_utc": "timestamp",
        "zone": "string",
        "production_type": "string",
        "measure": "string",
        "value_mw": "double",
        "delivery_date": "date",
    },
}


def curate(spark, source, target, dataset):
    """Rewrite one dataset as one parquet file per delivery month."""
    columns = SCHEMAS[dataset]
    raw = spark.read.parquet(f"{source}/{dataset}")

    curated = raw.select(
        [F.col(name).cast(kind).alias(name) for name, kind in columns.items()]
    ).withColumn("month", F.date_format("delivery_date", "yyyy-MM"))

    (
        curated
        # All rows of a month go to the same task, so each month becomes one file.
        .repartition("month")
        .write.mode("overwrite")
        .partitionBy("month")
        .parquet(f"{target}/{dataset}")
    )


def main():
    source, target = sys.argv[1], sys.argv[2]
    spark = (
        SparkSession.builder.appName("curate")
        # Timestamps are stored as UTC instants; show and convert them in UTC.
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    for dataset in SCHEMAS:
        curate(spark, source, target, dataset)
    spark.stop()


if __name__ == "__main__":
    main()