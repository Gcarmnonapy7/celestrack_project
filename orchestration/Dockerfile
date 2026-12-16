FROM apache/airflow:2.10.5-python3.12

USER root

RUN python -m venv /opt/orbital-venv \
    && /opt/orbital-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/orbital-venv/bin/pip install --no-cache-dir \
        "dlt[duckdb]>=1.4.0,<2.0.0" \
        "dbt-duckdb>=1.9.0,<2.0.0" \
        "duckdb==2.0.1" \
        "pandas>=2.2.0,<3.0.0" \
        "requests>=2.32.0,<3.0.0" \
    && chmod -R a+rX /opt/orbital-venv

USER airflow
