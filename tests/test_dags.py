import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.models")            # skipped where Airflow is not installed (e.g. the Spark image)

DAG_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAG_DIR))          # so `from credit_tasks import ...` works, as in the container
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag  # noqa: E402

EXPECTED_TASKS = {
    "source_tick", "extract", "drift_check",
    "silver_accounts", "silver_statements", "silver_financing_plans", "silver_payments",
    "expectations_silver", "dbt_snapshot", "dbt_run", "dbt_test", "expectations_gold", "reconcile",
    "stream_publish", "stream_drain", "reconcile_stream",
}

# task -> the tasks that must finish right before it
EXPECTED_UPSTREAM = {
    "extract": {"source_tick"},
    "drift_check": {"extract"},
    "expectations_silver": {"silver_payments"},
    "dbt_snapshot": {"expectations_silver"},
    "dbt_run": {"dbt_snapshot"},
    "dbt_test": {"dbt_run"},
    "expectations_gold": {"dbt_test"},
    "reconcile": {"expectations_gold"},
    "stream_publish": {"source_tick"},
    "stream_drain": {"stream_publish"},
    "reconcile_stream": {"stream_drain", "silver_payments"},
}


def load():
    return DagBag(dag_folder=str(DAG_DIR), include_examples=False)


def test_dags_import_without_errors():
    assert load().import_errors == {}


def test_credit_daily_has_expected_tasks():
    dag = load().dags.get("credit_daily")
    assert dag is not None
    assert {t.task_id for t in dag.tasks} == EXPECTED_TASKS


def test_credit_daily_dependencies():
    dag = load().dags.get("credit_daily")
    for task_id, upstream in EXPECTED_UPSTREAM.items():
        assert dag.get_task(task_id).upstream_task_ids == upstream, task_id


def test_gate_tasks_do_not_retry():
    dag = load().dags.get("credit_daily")
    for task_id in ("drift_check", "dbt_test", "expectations_silver", "expectations_gold",
                    "reconcile", "reconcile_stream"):
        assert dag.get_task(task_id).retries == 0, task_id
