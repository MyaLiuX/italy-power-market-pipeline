FROM astrocrpublic.azurecr.io/runtime:3.3-12

# dbt runs from its own virtualenv: its pins on google-cloud libraries would
# otherwise conflict with the ones Airflow's Google provider needs.
# Keep the versions in step with pyproject.toml.
RUN python -m venv dbt_venv && \
    dbt_venv/bin/pip install --no-cache-dir "dbt-core>=1.12,<2" "dbt-bigquery>=1.12,<2"
