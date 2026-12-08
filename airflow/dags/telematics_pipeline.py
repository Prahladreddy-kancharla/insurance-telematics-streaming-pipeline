"""Hourly orchestration of the batch side of the pipeline.

Bronze and silver run as `availableNow` streaming jobs, so each run picks up
exactly the data that arrived since the last checkpoint and then stops. That
gives streaming semantics (exactly-once, dedupe state) at batch cost.

Quality gates sit between layers: if a check fails, downstream tasks don't run.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/telematics"  # where the repo is mounted on the worker
ENV = {"PYTHONPATH": f"{PROJECT_DIR}/src", "TABLE_FORMAT": "delta", "SOURCE": "kafka"}

default_args = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}

with DAG(
    dag_id="telematics_pipeline",
    description="Kafka -> bronze -> silver -> gold -> Snowflake (dbt)",
    start_date=datetime(2026, 11, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["telematics", "insurance"],
) as dag:

    def job(task_id: str, module: str, args: str = "") -> BashOperator:
        return BashOperator(
            task_id=task_id,
            bash_command=f"cd {PROJECT_DIR} && python -m telematics.{module} {args}",
            env=ENV,
            append_env=True,
        )

    bronze = job("bronze_ingest", "jobs.bronze_ingest")
    silver = job("silver_transform", "jobs.silver_transform")
    silver_qc = job("silver_quality_gate", "jobs.quality_checks", "--layer silver")
    gold = job("gold_aggregates", "jobs.gold_aggregates")
    gold_qc = job("gold_quality_gate", "jobs.quality_checks", "--layer gold")

    upload = BashOperator(
        task_id="upload_exports_to_s3",
        bash_command=f"aws s3 sync {PROJECT_DIR}/data/lake/exports s3://$LAKE_BUCKET/exports/",
    )
    load_snowflake = BashOperator(
        task_id="copy_into_snowflake",
        bash_command=f"snowsql -f {PROJECT_DIR}/snowflake/load_gold.sql",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT_DIR}/dbt && dbt build --profiles-dir . --target snowflake",
    )

    bronze >> silver >> silver_qc >> gold >> gold_qc >> upload >> load_snowflake >> dbt_build
