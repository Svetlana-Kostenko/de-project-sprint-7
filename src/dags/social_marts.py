import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


SCRIPTS = Path(os.getenv("SOCIAL_SCRIPTS_DIR", Path(__file__).resolve().parents[1] / "scripts"))

default_args = {
    "conn_id": "spark_default",
    "conf": {"spark.yarn.submit.waitAppCompletion": "true"},
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
}

with DAG(
    dag_id="social_marts_daily",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=os.getenv("SOCIAL_CRON", "0 3 * * *"),
    default_args=default_args,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "social"],
) as dag:

    raw = SparkSubmitOperator(
        task_id="load_raw",
        application=str(SCRIPTS / "raw.py"),
    )

    staging = SparkSubmitOperator(
        task_id="build_staging",
        application=str(SCRIPTS / "staging.py"),
    )

    marts = SparkSubmitOperator(
        task_id="build_marts",
        application=str(SCRIPTS / "marts.py"),
    )

    raw >> staging >> marts
