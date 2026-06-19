# -------------------------------------------------------------------
# Purpose:
# Airflow DAG to orchestrate Project 1 FHV batch pipeline
#
# Task order:
# 1. Raw ingestion
# 2. Transformation
# 3. Analytics build
# 4. Data quality checks
# -------------------------------------------------------------------

from datetime import datetime, timedelta

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


PROJECT_ROOT = "/home/sayali/de-workspace/Project_1"
PROJECT_PYTHON = f"{PROJECT_ROOT}/.venv/bin/python"
SPARK_TMP_DIR = f"{PROJECT_ROOT}/spark-tmp"


default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}


with DAG(
    dag_id="project1_fhv_batch_pipeline",
    description="End-to-end PySpark batch pipeline for NYC FHV trip data",
    start_date=datetime(2026, 6, 18),
    schedule="@daily",
    catchup=False,
    default_args=default_args,
    tags=["portfolio", "pyspark", "batch", "fhv"],
) as dag:

    raw_ingest = BashOperator(
        task_id="raw_ingest",
        bash_command=(
            f"set -e; "
            f"cd {PROJECT_ROOT}; "
            f"export TMPDIR={SPARK_TMP_DIR}; "
            f"{PROJECT_PYTHON} jobs/01_raw_ingest.py"
        ),
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=(
            f"set -e; "
            f"cd {PROJECT_ROOT}; "
            f"export TMPDIR={SPARK_TMP_DIR}; "
            f"{PROJECT_PYTHON} jobs/02_transform.py"
        ),
    )

    build_analytics = BashOperator(
        task_id="build_analytics",
        bash_command=(
            f"set -e; "
            f"cd {PROJECT_ROOT}; "
            f"export TMPDIR={SPARK_TMP_DIR}; "
            f"{PROJECT_PYTHON} jobs/03_build_analytics.py"
        ),
    )

    data_quality_checks = BashOperator(
        task_id="data_quality_checks",
        bash_command=(
            f"set -e; "
            f"cd {PROJECT_ROOT}; "
            f"export TMPDIR={SPARK_TMP_DIR}; "
            f"{PROJECT_PYTHON} jobs/04_data_quality_checks.py"
        ),
    )

    raw_ingest >> transform >> build_analytics >> data_quality_checks
