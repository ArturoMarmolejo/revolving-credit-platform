import os
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow,models")            # skipped where Airflow is not installed (e.g. the Spark image)

DAG_DIR = Path(__file__).resolve().parents[1] / "airflow" / "dags"
sys.path.insert(0, str(DAG_DIR))          # so `from credit_tasks import ...` works, as in the container
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")

from airflow.models import DagBag  # noqa: E402

EXPECTED_ORDER = [
    "source_tick", "extract", "drift_check",
    "silver_accounts", "silver_statements", "silver_financing_plans", "silver_payments",
    "expectations_silver", "dbt_snapshot", "dbt_run", "dbt_test", "expectations_gold", "reconcile",
]


def load():
    return DagBag(dag_folder=str(DAG_DIR), include_examples=False)


def test_dags_import_without_errors():
    assert load().import_errors == {}


def test_credit_daily_has_expected_tasks_in_order():
    dag = load().dags.get("credit_daily")
    assert dag is not None
    assert [t.task_id for t in dag.topological_sort()] == EXPECTED_ORDER


def test_gate_tasks_do_not_retry():
    dag = load().dags.get("credit_daily")
    for task_id in ("drift_check", "dbt_test", "expectations_silver", "expectations_gold", "reconcile"):
        assert dag.get_task(task_id).retries == 0, task_id
