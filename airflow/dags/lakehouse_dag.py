"""Airflow DAG orchestrating the medallion lakehouse end to end.

ingest → spark silver (Iceberg) → spark gold aggregates → dbt build (+tests)
→ load BigQuery. Spark steps run inside the spark-iceberg container via
`docker compose exec`; dbt + ingest + load run on the host venv.

Designed to be dropped into an Airflow `dags/` folder; the BashOperators
assume the repo at PROJECT and the compose stack already up.
"""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/opt/project"   # bind-mount the repo here in your Airflow worker
SPARK = ("docker compose exec -T spark-iceberg spark-submit "
         "--driver-memory 4g")

default_args = {"retries": 1}

with DAG(
    dag_id="nyc_lakehouse",
    schedule="@monthly",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    default_args=default_args,
    tags=["lakehouse", "spark", "iceberg", "dbt", "bigquery"],
) as dag:

    ingest = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"cd {PROJECT} && python -m src.ingest",
    )
    silver = BashOperator(
        task_id="spark_silver_iceberg",
        bash_command=f"cd {PROJECT} && {SPARK} "
                     "/home/iceberg/src/transform_silver.py",
    )
    gold = BashOperator(
        task_id="spark_gold_aggregates",
        bash_command=f"cd {PROJECT} && {SPARK} "
                     "/home/iceberg/src/build_gold_spark.py",
    )
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT}/dbt && dbt build --profiles-dir .",
    )
    load_bq = BashOperator(
        task_id="load_bigquery",
        bash_command=f"cd {PROJECT} && python -m src.load_bigquery",
    )

    ingest >> silver >> gold >> dbt_build >> load_bq
