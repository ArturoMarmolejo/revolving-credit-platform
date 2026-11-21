"""Daily Revolving Credit pipeline: source tick (simulation) -> extract -> drift check
-> Silver (4 Spark jobs) -> expectations (silver) -> dbt snapshot -> dbt run -> dbt test
-> expectations (gold) -> reconcile vs ledger."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from credit_tasks import run_in_spark_client

DBT_ENV = {
    "DBT_PROFILES_DIR": "/workspace/dbt",
    "DBT_TARGET_PATH": "/tmp/dbt_target",
    "DBT_LOG_PATH": "/tmp/dbt_logs",
}


def sh(task_id, cmd, workdir="/workspace", env=None, retries=1):
    """One task = one command run inside the spark-client container."""
    return PythonOperator(
        task_id=task_id,
        python_callable=run_in_spark_client,
        op_kwargs={"cmd": cmd, "workdir": workdir, "env": env},
        retries=retries,
    )


with DAG(
    "credit_daily",
    start_date=datetime(2026, 1, 1),
    schedule=None,            # manual for now; we will set a daily schedule later
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "arturo", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["credit"],
) as dag:

    # SIMULATION ONLY: in real life the source system produces a new day by itself
    source_tick = sh(
        "source_tick",
        'curl -sf -X POST -H "X-API-Key: $API_KEY" '
        '"http://credit-api:8000/admin/tick?payments=2000&updates=500"',
    )
    extract = sh("extract", "python3 -m extract.run_extract --sink hdfs:///bronze")
    # exit code 2 = breaking schema change -> task fails, nothing after it runs; retrying cannot help
    drift_check = sh("drift_check", "python3 -m quality.schema_drift", retries=0)

    silver = [
        sh(f"silver_{name}", f"spark-submit spark/silver/{name}.py")
        for name in ["accounts", "statements", "financing_plans", "payments"]
    ]

    dbt_snapshot = sh("dbt_snapshot", "dbt snapshot", "/workspace/dbt", DBT_ENV)
    dbt_run = sh("dbt_run", "dbt run", "/workspace/dbt", DBT_ENV)
    dbt_test = sh("dbt_test", "dbt test", "/workspace/dbt", DBT_ENV, retries=0)
    # zero tolerance: any difference vs the ledger fails the run (retrying cannot fix wrong data)
    reconcile = sh(
        "reconcile",
        "spark-submit quality/reconcile.py --days 7",
        retries=0,
    )
    
    # data-quality gates (Great Expectations): a failed CRITICAL rule fails the run
    expectations_silver = sh(
        "expectations_silver",
        "spark-submit quality/run_expectations.py --layer silver",
        retries=0,
    )
    expectations_gold = sh(
        "expectations_gold",
        "spark-submit quality/run_expectations.py --layer gold",
        retries=0,
    )

    (source_tick >> extract >> drift_check
     >> silver[0] >> silver[1] >> silver[2] >> silver[3]
     >> expectations_silver
     >> dbt_snapshot >> dbt_run >> dbt_test
     >> expectations_gold >> reconcile)
