# End-to-End Plan: Airflow + PySpark for E-commerce ETL

## 1. Objectives and Scope

Establish an Apache Airflow environment running in Docker Desktop on Windows to orchestrate a daily ETL pipeline for the UCI Online Retail dataset. Airflow serves as the orchestration plane: scheduling, verifying preconditions, submitting Spark jobs, managing retries, monitoring status, and summarizing results. PySpark / Spark serves as the compute plane: reading, transforming, and writing data.

The final system is engineered for 6–12 months of operational maintainability:

- Docker Compose orchestrates Airflow, PostgreSQL, Spark Master, and Spark Workers.
- Airflow UI discovers the DAG and executes the pipeline end-to-end.
- Three Spark applications (Cleaning, RFM, and Anomalies) execute via Airflow.
- Outputs, logs, metadata, and configurations persist reliably across container restarts.
- Includes automated tests, installation guides, backup/restore runbooks, and maintenance policies.

## 2. Current Baseline and Starting Point

The repository contains:

- `scripts/split_raw_by_day.py`: Splits the raw source CSV into a daily raw landing zone.
- `scripts/pyspark_clean.py`: Cleans raw transactions, outputs curated Parquet, rejected rows, and DQ metrics.
- `scripts/pyspark_anomalies.py`: Flags anomalous invoices from curated Parquet.
- `scripts/pyspark_rfm.py`: Computes RFM scores, customer segments, and churn flags.
- `docs/profiling/data_profiling.ipynb`: Profiling foundation for cleaning business rules and analytics thresholds.

All three Spark jobs have verified CLI interfaces, input/output contracts, and unit/integration tests under `tests/`.

## 3. Target Architecture

```text
Windows Host
  |
  +-- Docker Desktop / Docker Compose (etl-network)
       |
       +-- PostgreSQL
       |     +-- Airflow metadata database (persistent volume)
       |
       +-- Airflow Webserver
       |     +-- Airflow UI (port 8080)
       |
       +-- Airflow Scheduler (LocalExecutor)
       |     +-- Submits and monitors tasks; executes 2 concurrent analytics tasks
       |
       +-- Spark Master (spark://spark-master:7077)
       |
       +-- Spark Worker 1 & Worker 2
             +-- Spark executors
```

Persistent named volumes:
- `pipeline_data -> /opt/project/data` (Airflow + Spark shared runtime storage)
- `postgres_data -> /var/lib/postgresql/data` (PostgreSQL metadata)

Bind mounts:
- `./scripts -> /opt/project/scripts:ro`
- `./dags -> /opt/airflow/dags:ro`
- `./logs -> /opt/airflow/logs`

The host files `data/data.csv` and `data/raw/` serve as source seeds. The `data-bootstrap` container copies them into `pipeline_data`; curated, analytics, and audit outputs exist strictly inside the shared volume.

The Airflow image includes Java 17, `spark-submit`, and the Apache Spark provider. `SparkSubmitOperator` runs from Airflow containers in client deploy mode, submitting tasks to `spark://spark-master:7077`. Spark executors on workers read and write to the shared `/opt/project/data` volume. Airflow, Spark, and Java are never installed directly on Windows.

## 4. Data Contract and Path Conventions

```text
/opt/project/data/
  data.csv                                      # Source CSV
  raw/dt=YYYY-MM-DD/transactions.csv            # Daily landing zone
  curated/year=YYYY/month=MM/day=DD/            # Cleaned Parquet partitions
  analytics/rfm_daily/dt=YYYY-MM-DD/            # RFM Parquet partitions
  audit/anomalies/dt=YYYY-MM-DD/                # Anomalies Parquet partitions
  audit/rejected/dt=YYYY-MM-DD/                 # Quarantined raw rows
  audit/dq_metrics/dt=YYYY-MM-DD/
    clean.json
    rfm.json
    anomalies.json
```

Core principles:

- DAG runs use logical dates / data intervals (`{{ ds }}`), never the system clock.
- All jobs accept `--date YYYY-MM-DD --data-root /opt/project/data`.
- Reruns for the same day overwrite only that day's partition (dynamic partition overwrite).
- Raw source data is immutable; `split_raw_by_day.py` is a standalone preparation step.
- Non-trading days (e.g., Saturdays) produce no folder; the DAG intentionally skips them.

## 5. DAG Workflow Design

```text
start_pipeline
       |
validate_raw_data
       |
submit_pyspark_etl
       |
  +----+--------------------+
  |                         |
compute_rfm_metrics   detect_anomalies
  |                         |
  +-----------+-------------+
              |
      notify_completion
```

### 5.1 DAG Configuration

- File: `dags/ecommerce_etl_dag.py`.
- Schedule: `@daily`; partition date is derived from `logical_date` (`{{ ds }}`).
- `catchup=False` for standard operations; backfills are triggered with explicit date ranges.
- `max_active_runs=1` ensures historical backfill dates run sequentially, preventing anomaly detection from missing previous curated history.
- LocalExecutor configured with `parallelism >= 2`, enabling RFM and Anomalies to execute concurrently.
- Finite retries, retry exponential backoff, execution timeouts, and structured logging.

### 5.2 Task Responsibilities

| Task | Operator | Responsibility |
| --- | --- | --- |
| `start_pipeline` | `EmptyOperator` | Marks the beginning of a DAG run. |
| `validate_raw_data` | `PythonOperator` | Verifies daily raw file existence, size, header schema, and rows. Non-trading days raise `AirflowSkipException`; empty or corrupt files fail for retries. |
| `submit_pyspark_etl` | `SparkSubmitOperator` | Executes `pyspark_clean.py` for logical date; verifies exit code and metrics. |
| `compute_rfm_metrics` | `SparkSubmitOperator` | Executes `pyspark_rfm.py` across historical curated data up to snapshot day. |
| `detect_anomalies` | `SparkSubmitOperator` | Executes `pyspark_anomalies.py` against historical invoices preceding snapshot day. |
| `notify_completion` | `PythonOperator` | Configured with `ALL_DONE` trigger rule; reads JSON metrics, logs summary table, and raises exceptions if upstream tasks failed or were skipped. |

Heavy data processing is never placed inside PythonOperator. Airflow strictly validates and orchestrates; transformation runs on Spark.

## 6. Phased Implementation Plan

### Phase 0 -- Branch Baseline
1. Branch from `rfm-metrics` into `feature/full-orchestration`.
2. Confirm unified CLI interface across the three Spark scripts.
3. Validate unit and integration test coverage under `tests/`.

### Phase 1 -- Raw Landing Zone and Spark Verification
1. Run `split_raw_by_day.py` to generate `data/raw/dt=...` partitions from `data/data.csv`.
2. Execute smoke tests on cleaning, RFM, and anomaly detection.
3. Verify output Parquet partitions, rejected data, and DQ metrics JSON files.

### Phase 2 -- Docker Compose and Persistent Storage
1. Setup `docker-compose.yml`, `.env.example`, `docker/airflow/Dockerfile`.
2. Configure services: `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker-1`, `spark-worker-2`, `data-bootstrap`.
3. Verify persistent storage: named volumes for PostgreSQL and `pipeline_data`; bind mounts for `./dags`, `./scripts`, and `./logs`.

### Phase 3 -- Secrets, Connections, and Security Baseline
1. Maintain `.env.example` with variable names without actual secrets.
2. Keep local `.env` in `.gitignore`.
3. Provision `spark_default` connection pointing to `spark://spark-master:7077` with client deploy mode.
4. Keep secrets out of DAG code.

### Phase 4 -- DAG Integration
1. Implement `dags/ecommerce_etl_dag.py` with typed arguments and template dates.
2. Configure Spark resource allocations: `"spark.cores.max": "1"` for concurrent analytics tasks.
3. Lower shuffle partitions (`spark.sql.shuffle.partitions: "4"`) and enable AQE.
4. Implement exception re-raising in `notify_completion` to prevent hiding errors under `ALL_DONE`.
5. Maintain `tests/test_dag_structure.py` asserting task IDs, dependencies, and trigger rules.

### Phase 5 -- End-to-End Testing

| Scenario | Expected Outcome |
| --- | --- |
| Happy path (trading day) | Curated, RFM, anomalies, and metrics generated; DAG run succeeds. |
| Concurrent execution | RFM and anomaly task instances overlap in execution timestamps. |
| Missing raw file on weekend | `validate_raw_data` and downstream tasks intentionally skipped. |
| Corrupt or empty raw file | Validation fails; triggers configured retries without running Spark. |
| Deliberate Spark failure | Airflow retries per policy, logs diagnostic details, and marks DAG failed. |
| Rerun for same date | Overwrites target date partitions dynamically without duplicate records. |
| Historical backfill | Dates process sequentially; non-trading days skip cleanly; outputs partitioned. |
| Stack restart | Airflow metadata, logs, and generated datasets persist intact. |

### Phase 6 -- Monitoring, Backup, and Maintenance
1. Monitor via Airflow UI (Grid/Graph, task logs, retries) and daily JSON metrics.
2. Scheduled PostgreSQL metadata dumps via `pg_dump` stored outside Docker volumes.
3. Volume snapshot strategy for `pipeline_data`.
4. Pinned Docker image tags and dependencies.

### Phase 7 -- Documentation and Handoff
1. `docs/SETUP.md`: Prerequisites, configuration, build, UI access, troubleshooting.
2. `docs/REPORT.md`: Architecture, idempotency, data contracts, and verification status.
3. `docs/RUNBOOK.md`: Daily operations, incident triage, reruns, backfills, restore drills.
4. `README.md`: Quick start, system architecture, and operational guidelines.

## 7. Final Acceptance Criteria

1. Docker Compose successfully runs PostgreSQL, Airflow, Spark Master, and Spark Workers.
2. Airflow UI is accessible; DAG is parsed without errors against persistent PostgreSQL metadata.
3. `spark_default` connection submits jobs to Spark Master in client deploy mode.
4. Airflow and Spark access shared storage for raw, curated, analytics, and audit data.
5. DAG runs end-to-end; RFM and anomaly detection execute concurrently without core contention.
6. Retries, error handling, idempotent reruns, weekend skips, and backfills operate as designed.
7. Output adheres to the Parquet partition contract; metrics and logs verify data integrity.
8. No plaintext secrets in DAG files or Git repository.
9. Documentation enables any team member to replicate, operate, and maintain the stack.
