FROM apache/airflow:2.10.5-python3.12

USER root

RUN python -m venv /opt/orbital-venv \
    && /opt/orbital-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/orbital-venv/bin/pip install --no-cache-dir \
        "dlt[duckdb,parquet,s3]>=1.4.0,<2.0.0" \
        "dbt-duckdb>=1.9.0,<2.0.0" \
        "duckdb==2.0.1" \
        "pandas>=2.2.0,<3.0.0" \
        "requests>=2.32.0,<3.0.0" \
    && mkdir -p /opt/duckdb_extensions \
    && /opt/orbital-venv/bin/python -c "import duckdb; c = duckdb.connect(); c.execute(\"SET extension_directory='/opt/duckdb_extensions'; INSTALL httpfs;\")" \
    && chmod -R a+rX /opt/orbital-venv /opt/duckdb_extensions

USER airflow
