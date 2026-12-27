"""Rebuild the curated files and the warehouse after new raw data lands.

Issue 13. Runs whenever an ingestion task updates the landing zone (daily
ingestion or monthly backfill), so nothing after ingestion is manual.
BigQuery needs no load step: its raw tables are external tables over the
curated files (issue 27).
"""

import pendulum

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag

from include.assets import RAW_LANDING_ZONE

AIRFLOW_HOME = "/usr/local/airflow"
DBT = f"{AIRFLOW_HOME}/dbt_venv/bin/dbt"


@dag(
    schedule=[RAW_LANDING_ZONE],
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Rome"),
    catchup=False,
    # curate rewrites every curated file, so two runs at once would overwrite
    # each other. An update that lands during a run starts the next one.
    max_active_runs=1,
    tags=["transform"],
    default_args={
        "retries": 1,
        "retry_delay": pendulum.duration(minutes=10),
    },
)
def transform():
    """Spark curate, then dbt build."""

    curate = BashOperator(
        task_id="spark_curate",
        # curate.py finds the GCS connector jar by a path relative to here.
        cwd=AIRFLOW_HOME,
        bash_command="python spark/curate.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        cwd=f"{AIRFLOW_HOME}/dbt",
        # deps installs dbt_utils at the version locked in package-lock.yml.
        bash_command=f"{DBT} deps && {DBT} build",
    )

    curate >> dbt_build


transform()
