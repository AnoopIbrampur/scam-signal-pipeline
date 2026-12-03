# Thin layer on the official image: only our extra Python packages.
# Our code (dags/, pipeline/, sql/) is mounted as volumes, not baked in,
# so editing a file doesn't need an image rebuild.
ARG AIRFLOW_VERSION=3.3.2
FROM apache/airflow:${AIRFLOW_VERSION}-python3.12
ARG AIRFLOW_VERSION
COPY docker/airflow-requirements.txt /tmp/requirements.txt
# The constraints file pins every transitive dependency to versions Airflow was tested with,
# so our installs can't silently upgrade something Airflow depends on.
RUN if grep -qv '^\s*#' /tmp/requirements.txt; then \
      pip install --no-cache-dir -r /tmp/requirements.txt \
        --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"; \
    fi
