"""Daily orchestration for the UCI Online Retail PySpark pipeline.

Airflow decides *when* the jobs run and handles their dependencies.  The
transformation work stays in the PySpark applications submitted to the shared
Spark cluster.  A run's logical date is the raw/curated data partition date.
"""

import csv
import json
import logging
import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException, AirflowSkipException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)
from airflow.sensors.filesystem import FileSensor
from airflow.utils.trigger_rule import TriggerRule

log = logging.getLogger(__name__)

DATA_ROOT = os.environ.get("PROJECT_DATA_ROOT", "/opt/project/data")
SCRIPTS_ROOT = os.environ.get("PROJECT_SCRIPTS_ROOT", "/opt/project/scripts")
RAW_HEADER = [
    "InvoiceNo",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "UnitPrice",
    "CustomerID",
    "Country",
]


def partition_date(context):
    """Return the UTC logical date used for every data path.

    Airflow's manual trigger command gives a daily run an interval ending on
    its execution date.  The project contract is explicit that ``{{ ds }}``
    names the raw partition, so use the logical date rather than the preceding
    interval start for both manual runs and backfills.
    """
    return context["logical_date"].in_timezone("UTC").date().isoformat()


def validate_raw_data(**context):
    """Validate the landing file before requesting Spark resources.

    This dataset intentionally has days without transactions.  A missing file
    is therefore a successful skip, whereas an empty file or bad header is an
    operational failure that Airflow may retry.
    """
    day = partition_date(context)
    raw_file = Path(DATA_ROOT) / "raw" / f"dt={day}" / "transactions.csv"

    if not raw_file.is_file():
        raise AirflowSkipException(
            f"No raw partition for {day}: {raw_file}. Treating as no-data day."
        )
    if raw_file.stat().st_size == 0:
        raise AirflowException(f"Raw partition is empty: {raw_file}")

    try:
        with raw_file.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            first_row = next(reader, None)
    except OSError as exc:
        raise AirflowException(f"Cannot read raw partition {raw_file}: {exc}") from exc

    if header != RAW_HEADER:
        raise AirflowException(
            f"Unexpected raw header for {day}. Expected {RAW_HEADER}; got {header}."
        )
    if not first_row:
        raise AirflowException(f"Raw partition has a header but no data rows: {raw_file}")
    if len(first_row) != len(RAW_HEADER):
        raise AirflowException(
            f"First raw data row has {len(first_row)} fields, expected "
            f"{len(RAW_HEADER)}: {raw_file}"
        )

    file_size_bytes = raw_file.stat().st_size
    result = {
        "status": "READY",
        "date": day,
        "filename": raw_file.name,
        "path": str(raw_file),
        "size_bytes": file_size_bytes,
    }
    log.info(
        "Raw validation succeeded | date=%s | file=%s | size_bytes=%d | path=%s",
        day, raw_file.name, file_size_bytes, raw_file
    )
    return result


def _read_metrics(day, name):
    path = Path(DATA_ROOT) / "audit" / "dq_metrics" / f"dt={day}" / name
    if not path.is_file():
        return {"status": "MISSING", "path": str(path)}
    try:
        with path.open(encoding="utf-8") as handle:
            return json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        return {"status": "UNREADABLE", "path": str(path), "error": str(exc)}


def notify_completion(**context):
    """Log a compact, durable run summary from the jobs' metrics artifacts."""
    day = partition_date(context)
    dag_run = context["dag_run"]
    task_states = {
        task_instance.task_id: task_instance.state
        for task_instance in dag_run.get_task_instances()
        if task_instance.task_id != "notify_completion"
    }

    try:
        clean_metrics = _read_metrics(day, "clean.json")
        rfm_metrics = _read_metrics(day, "rfm.json")
        anomalies_metrics = _read_metrics(day, "anomalies.json")

        raw_validation_meta = context["ti"].xcom_pull(
            task_ids="validate_raw_data", key="return_value"
        )

        summary = {
            "date": day,
            "task_states": task_states,
            "raw_validation": raw_validation_meta,
            "clean": clean_metrics,
            "rfm": rfm_metrics,
            "anomalies": anomalies_metrics,
        }

        # Log detailed summary table from the 3 JSON metric files for verification
        log.info("======================================================================")
        log.info("PIPELINE EXECUTION SUMMARY FOR %s", day)
        log.info("  Task States: %s", task_states)
        if raw_validation_meta and isinstance(raw_validation_meta, dict):
            log.info(
                "  [0] RAW (via XCom): filename=%s, size_bytes=%s",
                raw_validation_meta.get("filename"),
                raw_validation_meta.get("size_bytes"),
            )
        if clean_metrics.get("status") == "SUCCESS":
            log.info(
                "  [1] CLEAN: rows_read=%s, rows_clean=%s, rows_rejected=%s (reject_rate=%.2f%%), format_errors=%s, clean_revenue=%.2f GBP",
                clean_metrics.get("rows_read"), clean_metrics.get("rows_clean"),
                clean_metrics.get("rows_rejected"), (clean_metrics.get("reject_rate", 0) * 100),
                clean_metrics.get("format_errors"), clean_metrics.get("clean_revenue", 0.0),
            )
            log.info("      Rejected breakdown: %s", clean_metrics.get("rejected_by_reason", {}))
        else:
            log.info("  [1] CLEAN: %s", clean_metrics)

        if rfm_metrics.get("status") == "SUCCESS":
            log.info(
                "  [2] RFM: customers=%s, high_value=%s, inactive=%s, revenue=%.2f GBP, segments=%s",
                rfm_metrics.get("customers"), rfm_metrics.get("high_value_customers"),
                rfm_metrics.get("inactive_customers"), rfm_metrics.get("revenue", 0.0),
                rfm_metrics.get("customers_by_segment", {}),
            )
        else:
            log.info("  [2] RFM: %s", rfm_metrics)

        if anomalies_metrics.get("status") == "SUCCESS":
            log.info(
                "  [3] ANOMALIES: invoices_evaluated=%s, anomalies=%s (statistical=%s, fixed=%s), threshold_status=%s, history_invoices=%s",
                anomalies_metrics.get("invoices_evaluated"), anomalies_metrics.get("anomalies"),
                anomalies_metrics.get("above_statistical_count"), anomalies_metrics.get("above_fixed_count"),
                anomalies_metrics.get("threshold_status"), anomalies_metrics.get("history_invoices"),
            )
        else:
            log.info("  [3] ANOMALIES: %s", anomalies_metrics)
        log.info("======================================================================")
        log.info("E-commerce ETL run summary JSON: %s", json.dumps(summary, sort_keys=True))

        # Push granular XCom keys for easy inspection in the Airflow UI / downstream access
        ti = context["ti"]
        ti.xcom_push(key="clean_metrics", value=clean_metrics)
        ti.xcom_push(key="rfm_metrics", value=rfm_metrics)
        ti.xcom_push(key="anomalies_metrics", value=anomalies_metrics)
        ti.xcom_push(key="pipeline_status", value="SUCCESS")

        # 1. Detect failed upstream tasks: do not hide failures; trigger a pipeline failure
        failed_tasks = [
            task_id for task_id, state in task_states.items()
            if state in ("failed", "upstream_failed")
        ]
        if failed_tasks:
            raise AirflowException(
                f"Pipeline failed for {day}. Upstream failed tasks: {failed_tasks}"
            )

        # 2. Handle no-data days (when wait_for_raw_file or validate_raw_data was skipped)
        if (
            task_states.get("wait_for_raw_file") == "skipped"
            or task_states.get("validate_raw_data") == "skipped"
        ):
            raise AirflowSkipException(
                f"Pipeline skipped for {day}: No raw data transactions found."
            )

        return summary
    except AirflowSkipException as skip_exc:
        log.warning("Notify completion detected skip: %s", skip_exc)
        raise
    except AirflowException as fail_exc:
        log.error("Notify completion detected pipeline failure: %s", fail_exc)
        raise
    except Exception as exc:
        log.error("Unexpected error in notify_completion for %s: %s", day, exc)
        raise AirflowException(f"Error executing notify_completion: {exc}") from exc


default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    "sla": timedelta(hours=1),
}

with DAG(
    dag_id="ecommerce_daily_etl",
    description="Daily UCI Online Retail cleaning, RFM and anomaly pipeline.",
    default_args=default_args,
    start_date=pendulum.datetime(2010, 12, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    tags=["ecommerce", "pyspark", "daily-etl"],
    doc_md=__doc__,
) as dag:
    start_pipeline = EmptyOperator(task_id="start_pipeline")

    wait_for_raw_file = FileSensor(
        task_id="wait_for_raw_file",
        filepath=f"{DATA_ROOT}/raw/dt={{{{ ds }}}}/transactions.csv",
        poke_interval=15,
        timeout=100,
        mode="reschedule",
        soft_fail=True,
    )

    raw_validation = PythonOperator(
        task_id="validate_raw_data",
        python_callable=validate_raw_data,
    )

    submit_pyspark_etl = SparkSubmitOperator(
        task_id="submit_pyspark_etl",
        conn_id="spark_default",
        application=os.path.join(SCRIPTS_ROOT, "pyspark_clean.py"),
        conf={
            "spark.cores.max": "2",
            "spark.executor.cores": "1",
            "spark.executor.memory": "512m",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.adaptive.enabled": "true",
            "spark.hadoop.fs.permissions.umask-mode": "000",
        },
        application_args=[
            "--date",
            "{{ ds }}",
            "--data-root",
            DATA_ROOT,
        ],
        name="ecommerce-clean-{{ ds_nodash }}",
        verbose=False,
    )

    compute_rfm_metrics = SparkSubmitOperator(
        task_id="compute_rfm_metrics",
        conn_id="spark_default",
        application=os.path.join(SCRIPTS_ROOT, "pyspark_rfm.py"),
        conf={
            "spark.cores.max": "1",
            "spark.executor.cores": "1",
            "spark.executor.memory": "512m",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.adaptive.enabled": "true",
            "spark.hadoop.fs.permissions.umask-mode": "000",
        },
        application_args=[
            "--date",
            "{{ ds }}",
            "--data-root",
            DATA_ROOT,
        ],
        name="ecommerce-rfm-{{ ds_nodash }}",
        verbose=False,
    )

    detect_anomalies = SparkSubmitOperator(
        task_id="detect_anomalies",
        conn_id="spark_default",
        application=os.path.join(SCRIPTS_ROOT, "pyspark_anomalies.py"),
        conf={
            "spark.cores.max": "1",
            "spark.executor.cores": "1",
            "spark.executor.memory": "512m",
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.adaptive.enabled": "true",
            "spark.hadoop.fs.permissions.umask-mode": "000",
        },
        application_args=[
            "--date",
            "{{ ds }}",
            "--data-root",
            DATA_ROOT,
        ],
        name="ecommerce-anomalies-{{ ds_nodash }}",
        verbose=False,
    )

    completion = PythonOperator(
        task_id="notify_completion",
        python_callable=notify_completion,
        trigger_rule=TriggerRule.ALL_DONE,
        retries=0,
    )

    start_pipeline >> wait_for_raw_file >> raw_validation >> submit_pyspark_etl
    submit_pyspark_etl >> [compute_rfm_metrics, detect_anomalies] >> completion
