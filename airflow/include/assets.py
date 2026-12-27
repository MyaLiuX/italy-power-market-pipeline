"""Assets shared by the DAGs.

An asset is a name for a piece of data. A task lists it in `outlets` when it
updates that data; a DAG lists it in `schedule` to run after each update.
"""

from airflow.sdk import Asset

# The raw landing zone in GCS: one parquet file per dataset and delivery day.
RAW_LANDING_ZONE = Asset("entsoe_raw_landing_zone")
