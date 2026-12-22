"""Compact the raw landing zone into one parquet file per dataset and month.

The ingestion step writes one file per dataset and delivery day, because a
day is the unit ENTSO-E publishes and the unit a re-run overwrites. That
layout suits writing, not reading. This job rewrites each dataset as one
file per delivery month.

It changes how the data is stored, never what it means: no joins, no
filling, no categories. Those belong to dbt.

The output is rebuilt in full on every run.

Usage (from the repository root):
    uv run python spark/curate.py
"""

import os

from dotenv import load_dotenv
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


# The GCS connector jar, relative to the repository root.
GCS_CONNECTOR_JAR = "spark/jars/gcs-connector-4.0.12-shaded.jar"

# Client-side settings of the GCS connector inside this Spark process.
# They do not change the bucket itself (Terraform manages that).
# Hadoop 3.5, bundled with PySpark 4.x, ships defaults for these keys
# written with units, such as "64m"; the connector only reads plain numbers
# and fails on them. The same sizes are set here in bytes.
GCS_CONNECTOR_SETTINGS = {
    "fs.gs.block.size": "67108864",  # 64m
    "fs.gs.rewrite.max.chunk.size": "536870912",  # 512m
    "fs.gs.outputstream.buffer.size": "8388608",  # 8m
    "fs.gs.inputstream.inplace.seek.limit": "8388608",  # 8m
    "fs.gs.inputstream.min.range.request.size": "2097152",  # 2m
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


def build_spark(project_id):
    """Create a Spark session that can read and write gs:// paths."""
    builder = (
        SparkSession.builder.appName("curate")
        # Timestamps are stored as UTC instants; show and convert them in UTC.
        .config("spark.sql.session.timeZone", "UTC")
        # Put the GCS connector on the classpath.
        .config("spark.jars", GCS_CONNECTOR_JAR)
        # Tell Hadoop which class handles gs:// paths.
        .config(
            "spark.hadoop.fs.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem",
        )
        .config(
            "spark.hadoop.fs.AbstractFileSystem.gs.impl",
            "com.google.cloud.hadoop.fs.gcs.GoogleHadoopFS",
        )
        # Authenticate with Application Default Credentials, like ingestion.
        .config("spark.hadoop.fs.gs.auth.type", "APPLICATION_DEFAULT")
        .config("spark.hadoop.fs.gs.project.id", project_id)
    )
    for key, value in GCS_CONNECTOR_SETTINGS.items():
        builder = builder.config(f"spark.hadoop.{key}", value)
    return builder.getOrCreate()


def main():
    load_dotenv()
    bucket = os.environ["GCS_BUCKET_NAME"]
    project_id = os.environ["GCP_PROJECT_ID"]

    # Raw files sit at the bucket root, one folder per dataset.
    source = f"gs://{bucket}"
    # Curated files go under their own prefix, so an overwrite here never
    # touches the raw files.
    target = f"gs://{bucket}/curated"

    spark = build_spark(project_id)
    for dataset in SCHEMAS:
        curate(spark, source, target, dataset)
    spark.stop()


if __name__ == "__main__":
    main()