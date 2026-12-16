"""Daily Apache Airflow ELT DAG for the Space Debris & Satellite Lifecycle Warehouse."""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = os.environ.get("ORBITAL_PROJECT_DIR", "/opt/airflow/project")
VENV_BIN = os.environ.get("ORBITAL_VENV_BIN", "/opt/orbital-venv/bin")
AWS_ENDPOINT_URL = os.environ.get("AWS_ENDPOINT_URL", "http://localstack:4566")
RAW_S3_BUCKET = os.environ.get("RAW_S3_BUCKET", "orbital-warehouse-raw-landing-local")

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="orbital_elt_dag",
    description="Daily CelesTrak SATCAT ELT pipeline into DuckDB with SCD Type 2 snapshots and dbt data contracts",
    default_args=default_args,
    schedule="30 6 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["orbital", "elt", "duckdb", "dbt"],
) as dag:
    extract_load_satcat = BashOperator(
        task_id="extract_load_satcat",
        bash_command=(
            f"{VENV_BIN}/python {PROJECT_DIR}/ingestion/load_celestrak.py "
            f"--bucket {RAW_S3_BUCKET} --endpoint-url {AWS_ENDPOINT_URL}"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {PROJECT_DIR}/transform && {VENV_BIN}/dbt snapshot --profiles-dir .",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            f"cd {PROJECT_DIR}/transform && "
            f"{VENV_BIN}/dbt seed --profiles-dir . && "
            f"{VENV_BIN}/dbt run --profiles-dir ."
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {PROJECT_DIR}/transform && {VENV_BIN}/dbt test --profiles-dir .",
    )

    extract_load_satcat >> dbt_snapshot >> dbt_run >> dbt_test
