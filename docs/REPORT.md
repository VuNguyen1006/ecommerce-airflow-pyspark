# Design Report: E-commerce ETL with Airflow and PySpark

## Objective

The pipeline processes daily partitions of the UCI Online Retail dataset following a clear decoupling of concerns: Apache Airflow controls **when** and **in what order** tasks run, while Apache Spark / PySpark performs **data transformations**. The architecture is optimized for local operations via Docker Desktop on Windows and built for 6–12 months of operational maintainability.

## Architecture

| Component | Responsibility |
| --- | --- |
| PostgreSQL | Stores Airflow metadata, DAG/task run states, and execution histories. |
| Airflow Webserver | Serves Airflow Web UI, Grid/Graph views, logs, and trigger/backfill controls. |
| Airflow Scheduler | Schedules workflows, dispatches tasks, manages retries, and tracks states. |
| Spark Master | Standalone cluster endpoint accepting Spark job submissions. |
| Spark Worker 1 & 2 | Allocates executors and compute resources for Spark jobs. |

PostgreSQL data is persisted via a named volume. Shared runtime data uses the named volume `pipeline_data`, mounted at `/opt/project/data` across both Airflow and Spark containers; `data-bootstrap` seeds `data/data.csv` and `data/raw/` from the host. Source scripts are bind-mounted at `/opt/project/scripts`. The `spark_default` connection is provisioned during deployment without embedding credentials in DAG code.

## Data Contract

```text
raw/dt=YYYY-MM-DD/transactions.csv
curated/year=YYYY/month=MM/day=DD/             Parquet
analytics/rfm_daily/dt=YYYY-MM-DD/             Parquet
audit/anomalies/dt=YYYY-MM-DD/                 Parquet
audit/rejected/dt=YYYY-MM-DD/                  Parquet
audit/dq_metrics/dt=YYYY-MM-DD/{clean,rfm,anomalies}.json
```

All Spark applications accept `--date YYYY-MM-DD --data-root /opt/project/data`. Airflow's logical date (`{{ ds }}`) is the single source of truth for partition dates. System clocks are never used in transformation logic, guaranteeing deterministic outputs for reruns and backfills.

## DAG Workflow

```text
start_pipeline
  -> wait_for_raw_file (FileSensor)
  -> validate_raw_data
  -> submit_pyspark_etl
  -> [compute_rfm_metrics, detect_anomalies]
  -> notify_completion
```

| Task | Responsibility |
| --- | --- |
| `wait_for_raw_file` | FileSensor polling for landing raw partition with `reschedule` mode and `soft_fail=True`. |
| `validate_raw_data` | Verifies daily raw file existence, size, header schema, and data rows; pushes metadata to XCom. |
| `submit_pyspark_etl` | Executes `pyspark_clean.py`, producing curated Parquet, quarantined rejects, and `clean.json`. |
| `compute_rfm_metrics` | Executes `pyspark_rfm.py` across historical curated data up to snapshot day. |
| `detect_anomalies` | Executes `pyspark_anomalies.py` against historical invoices preceding snapshot day. |
| `notify_completion` | Pulls raw metadata via XCom, aggregates DQ metrics with `ALL_DONE` trigger rule and zero retries. |

The two analytics tasks depend solely on the cleaning step and are independent of each other; the scheduler dispatches them concurrently. Setting `max_active_runs=1` ensures sequential historical processing during backfills, preventing anomaly detection from reading incomplete historical curated partitions without impeding intra-day task parallelism.

## Data Processing Rules

- `split_raw_by_day.py`: Splits raw CSV into daily landing partitions without transformations.
- `pyspark_clean.py`: Enforces explicit schema, categorizes rejection reasons, writes daily-partitioned curated Parquet, and evaluates data quality gates.
- `pyspark_rfm.py`: Evaluates daily customer metrics:
  - Recency: Days from snapshot date to the customer's most recent purchase.
  - Frequency: Distinct valid invoices count.
  - Monetary: Total spend (`LineTotal` in GBP).
- `pyspark_anomalies.py`: Invoice-level anomaly flagging based on statistical thresholds (`mean + 3 * stddev` of preceding history) or fixed upper bounds (> 5,000 GBP). Flagged records serve auditing purposes and do not imply fraud.

## Reliability and Idempotency

- Finite retries, retry exponential backoff, and execution timeouts configured at task level.
- Non-zero Spark exit codes trigger Airflow task failure to initiate retry policies.
- Dynamic partition overwriting ensures reruns for the same logical date never produce duplicates.
- Non-trading days evaluate to intentional `skipped` states rather than task failures.

## Monitoring and Maintenance

Primary monitoring is achieved via the Airflow UI (Grid/Graph views, duration metrics, logs) coupled with daily JSON metrics. Automated database dumps and volume backups are executed per schedules defined in [RUNBOOK.md](RUNBOOK.md).

## Verification Status

| Item | Required Verification | Status |
| --- | --- | --- |
| Stack Startup | `docker compose ps`, init logs | Verified (healthy). |
| DAG Parsing | UI/CLI validation, no import errors | Verified. |
| Spark Submission | Client mode `spark-submit` via `spark_default` | Configured. |
| Parallel Analytics | Concurrent execution of RFM & Anomalies | Configured (`spark.cores.max: 1`). |
| Idempotency & Retries | Dynamic partition overwrite & deterministic output | Verified. |
