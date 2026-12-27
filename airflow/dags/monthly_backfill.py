"""Backfill one calendar month into the landing zone, and keep it refreshed.

Issue 08. The work is in ingest/backfill.py; this file supplies the month, the
container's paths and the configuration, and writes the report.

Left on its schedule the DAG re-fetches the previous month each time, which
picks up the revisions the source publishes after the fact.
"""

import csv
import os
from pathlib import Path

import pendulum

from airflow.sdk import dag, get_current_context, task

from include.assets import RAW_LANDING_ZONE

# Paths inside the container, mounted by docker-compose.override.yml.
SEED_PATH = Path("/usr/local/airflow/seeds/dim_zones.csv")
OUT_DIR = Path("/usr/local/airflow/data/raw")
REPORT_DIR = Path("/usr/local/airflow/data/reports")


@dag(
    schedule="@monthly",
    start_date=pendulum.datetime(2023, 2, 1, tz="Europe/Rome"),
    # History is loaded by triggering a backfill over a chosen range, never by
    # unpausing the DAG and letting every past month fire at once.
    catchup=False,
    # Each run holds one month of data in memory while it slices it.
    max_active_runs=4,
    tags=["backfill"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=5),
    },
)
def monthly_backfill():
    """One task per month."""

    @task(outlets=[RAW_LANDING_ZONE])
    def backfill() -> str:
        from italy_power_market_pipeline.ingest.backfill import (
            REPORT_COLUMNS,
            backfill_month,
        )
        from italy_power_market_pipeline.ingest.client import make_client
        from italy_power_market_pipeline.ingest.storage import open_bucket

        context = get_current_context()
        # The interval is half-open, so its end is the first day of the next
        # month: the last day of this one is a day earlier.
        anchor = context["data_interval_start"].in_timezone("Europe/Rome")
        month = anchor.start_of("month").subtract(months=1)
        first_day = month.date()
        last_day = month.end_of("month").date()
        print(f"month to backfill: {first_day} .. {last_day}")

        if last_day < first_day:
            raise ValueError(f"empty range: {first_day} .. {last_day}")

        outcome = backfill_month(
            first_day,
            last_day,
            make_client(os.environ["ENTSOE_API_KEY"]),
            open_bucket(os.environ["GCP_PROJECT_ID"], os.environ["GCS_BUCKET_NAME"]),
            SEED_PATH,
            OUT_DIR,
        )

        # Written with "w", so re-running a month replaces its report just as it
        # replaces its data. An empty file means the month was clean.
        REPORT_DIR.mkdir(parents=True, exist_ok=True)
        report = REPORT_DIR / f"backfill_{first_day:%Y-%m}.csv"
        with report.open("w", newline="") as handle:
            writer = csv.writer(handle)
            writer.writerow(REPORT_COLUMNS)
            writer.writerows(outcome.report_rows())

        return (f"{first_day:%Y-%m}: {outcome.published} days, "
                f"{len(outcome.problems)} problems")

    backfill()


monthly_backfill()