"""Smoke test: Airflow can run a command in spark-client."""
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from credit_tasks import run_in_spark_client

with DAG("smoke_spark_client", start_date=datetime(2026, 1, 1), schedule=None, catchup=False) as dag:
    PythonOperator(
        task_id="hello",
        python_callable=run_in_spark_client,
        op_args=["python3 --version && ls /workspace"],
    )
