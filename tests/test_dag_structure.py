"""Structural checks for the Airflow DAG.

These tests run in the Airflow image, where the Apache Spark provider is
installed.  They are skipped on lightweight developer environments that do not
have Airflow installed.
"""

import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("airflow")
pytest.importorskip("airflow.providers.apache.spark")

ROOT = Path(__file__).resolve().parents[1]
CONTAINER_DAG_PATH = Path("/opt/airflow/dags/ecommerce_etl_dag.py")
DAG_PATH = (
    CONTAINER_DAG_PATH
    if CONTAINER_DAG_PATH.is_file()
    else ROOT / "dags" / "ecommerce_etl_dag.py"
)


@pytest.fixture(scope="module")
def ecommerce_dag():
    spec = importlib.util.spec_from_file_location("ecommerce_etl_dag", DAG_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_expected_tasks_and_dependencies(ecommerce_dag):
    assert set(ecommerce_dag.task_ids) == {
        "start_pipeline",
        "wait_for_raw_file",
        "validate_raw_data",
        "submit_pyspark_etl",
        "compute_rfm_metrics",
        "detect_anomalies",
        "notify_completion",
    }
    assert ecommerce_dag.get_task("start_pipeline").downstream_task_ids == {
        "wait_for_raw_file"
    }
    assert ecommerce_dag.get_task("wait_for_raw_file").downstream_task_ids == {
        "validate_raw_data"
    }
    assert ecommerce_dag.get_task("validate_raw_data").downstream_task_ids == {
        "submit_pyspark_etl"
    }
    assert ecommerce_dag.get_task("submit_pyspark_etl").downstream_task_ids == {
        "compute_rfm_metrics",
        "detect_anomalies",
    }
    assert ecommerce_dag.get_task("compute_rfm_metrics").downstream_task_ids == {
        "notify_completion"
    }
    assert ecommerce_dag.get_task("detect_anomalies").downstream_task_ids == {
        "notify_completion"
    }


def test_spark_tasks_use_the_shared_connection_and_logical_date(ecommerce_dag):
    expected_scripts = {
        "submit_pyspark_etl": "pyspark_clean.py",
        "compute_rfm_metrics": "pyspark_rfm.py",
        "detect_anomalies": "pyspark_anomalies.py",
    }
    for task_id, script_name in expected_scripts.items():
        task = ecommerce_dag.get_task(task_id)
        assert task._conn_id == "spark_default"
        assert task.application.endswith(script_name)
        assert "{{ ds }}" in task.application_args


def test_dag_is_daily_and_serialises_backfill_runs(ecommerce_dag):
    assert ecommerce_dag.max_active_runs == 1
    assert ecommerce_dag.catchup is False
    assert ecommerce_dag.get_task("notify_completion").trigger_rule == "all_done"
    assert ecommerce_dag.get_task("notify_completion").retries == 0
    assert ecommerce_dag.dagrun_timeout is not None
