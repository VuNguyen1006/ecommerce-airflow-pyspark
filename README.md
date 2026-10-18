# E-commerce ETL: Apache Airflow + PySpark

Daily ETL pipeline for the **UCI Online Retail** dataset. Apache Airflow orchestrates execution schedules and dependencies, while Apache Spark / PySpark performs distributed data transformations. The entire Linux environment (Airflow, PostgreSQL, Spark Master, and Spark Workers) runs via Docker Desktop on Windows.

> **Status:** Docker infrastructure, DAG orchestration, and end-to-end tests are implemented. Commands in this document describe the target configuration; formal verification results are recorded in `docs/REPORT.md`.

## Target Architecture

```text
Docker Compose (etl-network)
  ├── postgres                 Airflow metadata DB (PostgreSQL 16)
  ├── airflow-webserver        Airflow Web UI (port 8080)
  ├── airflow-scheduler        Scheduler / LocalExecutor
  ├── spark-master             Spark Master (spark://spark-master:7077, UI port 8081)
  ├── spark-worker-1           Spark Worker 1 (1 core, 1GB RAM)
  └── spark-worker-2           Spark Worker 2 (1 core, 1GB RAM)

Persistent named volumes
  pipeline_data -> /opt/project/data  (Airflow + Spark shared runtime data)
  postgres_data -> PostgreSQL metadata

Source-code bind mounts
  ./scripts -> /opt/project/scripts:ro
  ./dags    -> /opt/airflow/dags:ro
  ./logs    -> /opt/airflow/logs
```

## Data Pipeline Flow

```text
Host seed: data/data.csv + data/raw/
  -> data-bootstrap copies seeds into pipeline_data
  -> /opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv
  -> curated/year=YYYY/month=MM/day=DD/       (Parquet)
  -> analytics/rfm_daily/dt=YYYY-MM-DD/       (Parquet)
  -> audit/anomalies/dt=YYYY-MM-DD/           (Parquet)
```

Data quality and summary JSON metrics are written to `/opt/project/data/audit/dq_metrics/dt=YYYY-MM-DD/` inside the `pipeline_data` shared volume. The host `data/` folder serves as the seed source; derived runtime datasets are not committed to Git.

## Project Structure

| Path | Purpose |
| --- | --- |
| `scripts/split_raw_by_day.py` | Splits raw CSV into daily landing partitions. |
| `scripts/pyspark_clean.py` | Cleans raw data, enforces schema, outputs curated/rejected Parquet and DQ metrics. |
| `scripts/pyspark_rfm.py` | Computes daily RFM metrics, customer segments, and churn flags. |
| `scripts/pyspark_anomalies.py` | Flags anomalous orders using historical mean/stddev and thresholds. |
| `dags/ecommerce_etl_dag.py` | Daily Airflow DAG `ecommerce_daily_etl`. |
| `tests/` | Unit and integration tests for Spark jobs and DAG structure. |

## Quick Start

1. Install Docker Desktop (WSL 2 backend), Git, and VS Code on Windows.
2. Create `.env` from `.env.example`, configure local passwords, and ensure `.env` is never committed.
3. Prepare the daily raw source seed in `data/raw/`:
   ```powershell
   python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
   ```
4. Build and start the stack:
   ```powershell
   docker compose up -d --build
   ```
   The `data-bootstrap` container copies seeds into the shared `pipeline_data` volume.
5. Access the Airflow UI at `http://localhost:8080` (credentials in `.env`), unpause and trigger `ecommerce_daily_etl`.

Step-by-step setup and troubleshooting guide: [SETUP.md](docs/SETUP.md). Operational runbook, backup, and backfills: [RUNBOOK.md](docs/RUNBOOK.md). Business logic and acceptance criteria: [REPORT.md](docs/REPORT.md). The complete LaTeX project report and its build instructions are under [latex/](latex/README.md); the repository-level technical call chain is documented in [DES.md](DES.md).

## Recorded Execution Evidence

The historical backfill for **2011-12-09** completed with **7/7 successful tasks**, and the full test suite passed **111 tests**. The [evidence folder](docs/evidence/README.md) contains the Airflow Graph View screenshot, execution log, test output, and a concise results summary.

## Operational Principles

- Every Spark job takes `--date YYYY-MM-DD --data-root /opt/project/data` inside containers.
- Airflow logical date (`{{ ds }}`) dictates the partition date; never use system clock in transformations.
- Reruns for the same day overwrite only that day's partition (dynamic partition overwrite / idempotency).
- Airflow is strictly for orchestration; heavy transformation workloads run on Spark.
- Passwords and secrets are never hardcoded in DAG files or committed to Git.
