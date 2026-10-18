# Airflow + Spark Environment Setup & Operations Guide

This guide covers setting up, managing, and executing the complete E-Commerce Data Engineering pipeline on Windows using Docker Desktop (WSL 2 backend). There is no need to install Airflow, Spark, or Java directly on Windows.

---

## 1. Prerequisites

- **OS:** Windows 10/11 64-bit with Docker Desktop and WSL 2 backend enabled.
- **Resources:** Recommended 4 CPUs, 8 GB RAM, and at least 10 GB free disk space allocated to Docker.
- **Source Data:** The repository must contain `data/data.csv` (UCI Online Retail dataset).

Check local versions in PowerShell:
```powershell
docker version
docker compose version
git status
```

---

## 2. Quick Start Cheat Sheet (5-Minute End-to-End Run)

For those who want to get the pipeline up and running immediately:

```powershell
# 1. Initialize environment variables
Copy-Item .env.example .env

# 2. Split raw data for a test window (Dec 01 to Dec 09, 2011)
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw --start-date 2011-12-01 --end-date 2011-12-09

# 3. Build and launch all Docker services
docker compose up -d --build

# 4. Unpause the DAG
docker compose exec airflow-scheduler airflow dags unpause ecommerce_daily_etl

# 5. Trigger an end-to-end run for 2011-12-09
docker compose exec airflow-scheduler airflow dags trigger -e 2011-12-09T00:00:00+00:00 ecommerce_daily_etl

# 6. Monitor task execution states
docker compose exec airflow-scheduler airflow tasks states-for-dag-run ecommerce_daily_etl manual__2011-12-09T00:00:00+00:00
```

---

## 3. Secrets & Environment Configuration

At the repository root, copy `.env.example` to `.env`:

```powershell
Copy-Item .env.example .env
git check-ignore .env
```

Review `.env` and configure passwords and ports if desired. Key defaults:
- `AIRFLOW_UID=50000`
- `AIRFLOW_WEBSERVER_PORT=8080`
- `SPARK_MASTER_PORT=7077`
- `SPARK_MASTER_WEBUI_PORT=8081`

---

## 4. Prepare Daily Raw Partitions

Airflow processes partitions by logical date from the shared named volume `pipeline_data`:

```text
/opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv
```

### Option 4A: Split a targeted test window (Dec 01 to Dec 09, 2011)
```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw `
  --start-date 2011-12-01 --end-date 2011-12-09
```

### Option 4B: Split the entire dataset (Dec 2010 to Dec 2011)
```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
```

> [!NOTE]
> The `data-bootstrap` container automatically seeds `data/data.csv` and `data/raw/` into the Docker volume `pipeline_data` upon stack startup. If you generate or modify raw data **after** Docker is already running, re-sync the volume with:
> ```powershell
> docker compose up data-bootstrap
> ```

---

## 5. Launching the Docker Stack

Build and start all 6 services:

```powershell
# Validate compose configuration
docker compose config

# Build Airflow custom image and start stack
docker compose up -d --build

# Verify container statuses
docker compose ps
```

**Expected Service Statuses:**
- `postgres`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker-1`, `spark-worker-2` $\rightarrow$ **`Up (healthy)`** or **`Up`**.
- `airflow-init`, `data-bootstrap` $\rightarrow$ **`Exited (0)`** (one-shot initialization).

If any service encounters issues, inspect logs:
```powershell
docker compose logs --tail 100 airflow-init
docker compose logs --tail 100 airflow-scheduler
docker compose logs --tail 100 spark-master
```

---

## 6. Verifying Connections and Shared Storage

Verify that Airflow connections and volume mounts are properly initialized:

```powershell
# Verify Spark connection
docker compose exec airflow-scheduler airflow connections get spark_default

# Verify FileSensor connection
docker compose exec airflow-scheduler airflow connections get fs_default

# Verify shared volume accessibility
docker compose exec spark-worker-1 ls -la /opt/project/data
docker compose exec airflow-scheduler ls -la /opt/project/scripts
```

---

## 7. Execution Examples: Running Pipeline & Tasks

> [!IMPORTANT]
> **Important Date Context:** The UCI Online Retail dataset spans **2010-12-01** to **2011-12-09**.
> Do not trigger the pipeline with current wall-clock dates (e.g. 2026), as the absence of raw files will cause `wait_for_raw_file` to skip downstream tasks. Always supply an execution date within the dataset's date range.

### Example 0: Unpause the DAG
Airflow DAGs are paused by default upon initial deployment. Unpause the DAG before triggering:
```powershell
docker compose exec airflow-scheduler airflow dags unpause ecommerce_daily_etl
```

### Example 1: Trigger a Single Daily Run via CLI (Recommended)
Trigger the full pipeline for a specific logical date (e.g., `2011-12-09`):

```powershell
docker compose exec airflow-scheduler airflow dags trigger `
  -e 2011-12-09T00:00:00+00:00 `
  ecommerce_daily_etl
```

Track the task execution states in real-time:
```powershell
docker compose exec airflow-scheduler airflow tasks states-for-dag-run `
  ecommerce_daily_etl manual__2011-12-09T00:00:00+00:00
```

> [!TIP]
> **Re-running an already triggered date (`DagRunAlreadyExists`):**
> Airflow enforces uniqueness for both the run ID and the logical date. A different
> `-r` value does not allow a second DagRun for the same logical date. To rerun the
> same partition, reset the existing task instances:
>    ```powershell
>    docker compose exec airflow-scheduler airflow tasks clear `
>      -s 2011-12-09 -e 2011-12-09 -y ecommerce_daily_etl
>    ```
> Use a custom `-r` only when the logical date has not been used before and a
> stable, human-readable run ID is useful for the experiment.

### Example 2: Trigger via Airflow Web UI
1. Open browser at `http://localhost:8080` (login with `admin` / `.env` password).
2. Locate DAG **`ecommerce_daily_etl`** and toggle it **ON** (unpause).
3. Click the arrow next to the Play button $\rightarrow$ select **Trigger DAG w/ config**.
4. In the **Logical date** field, enter: `2011-12-09T00:00:00+00:00`.
5. Click **Trigger** and watch the execution live in **Graph** or **Grid** view.

### Example 3: Test a Single Task in Isolation (`airflow tasks test`)
Run and debug individual tasks directly in the scheduler container without scheduling the entire DAG:

```powershell
# Test FileSensor (checks if dt=2011-12-09 partition exists)
docker compose exec airflow-scheduler airflow tasks test ecommerce_daily_etl wait_for_raw_file 2011-12-09

# Test raw data validation (checks manifest and CSV integrity)
docker compose exec airflow-scheduler airflow tasks test ecommerce_daily_etl validate_raw_data 2011-12-09

# Test Spark cleaning task
docker compose exec airflow-scheduler airflow tasks test ecommerce_daily_etl submit_pyspark_etl 2011-12-09

# Test RFM computation task
docker compose exec airflow-scheduler airflow tasks test ecommerce_daily_etl compute_rfm_metrics 2011-12-09

# Test anomaly detection task
docker compose exec airflow-scheduler airflow tasks test ecommerce_daily_etl detect_anomalies 2011-12-09
```

### Example 4: Running Historical Backfills across a Date Range
Catch up multiple historical partitions sequentially (`max_active_runs=1` ensures deterministic execution):

```powershell
docker compose exec airflow-scheduler airflow dags backfill `
  ecommerce_daily_etl `
  --start-date 2011-12-01 `
  --end-date 2011-12-09
```

### Example 4A: Reproduce the History-Aware RFM and Anomaly Experiment

Use a fresh project deployment (new PostgreSQL and `pipeline_data` volumes) if
the exact before/after metrics are required. On a shared or existing environment,
do not delete volumes; record the existing DagRuns and use an operator-approved
isolated clone instead.

Prepare the raw window and start the stack:

```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw `
  --start-date 2011-12-01 --end-date 2011-12-08
docker compose up -d --build
docker compose exec airflow-scheduler airflow dags unpause ecommerce_daily_etl
```

First run 2011-12-08 without curated history:

```powershell
docker compose exec airflow-scheduler airflow dags trigger `
  -e 2011-12-08T00:00:00+00:00 `
  -r manual__20111208_baseline `
  ecommerce_daily_etl

docker compose exec airflow-scheduler airflow tasks states-for-dag-run `
  ecommerce_daily_etl manual__20111208_baseline
```

Backfill the preceding dates in chronological order. The missing raw partition
for 2011-12-03 is expected to be skipped.

```powershell
docker compose exec airflow-scheduler airflow dags backfill `
  ecommerce_daily_etl `
  --start-date 2011-12-01 `
  --end-date 2011-12-07
```

Rerun only the two analytics branches and their summary for 2011-12-08. Cleaning
is intentionally left untouched so the experiment demonstrates recomputation
from newly available history:

```powershell
docker compose exec airflow-scheduler airflow tasks clear `
  -s 2011-12-08 -e 2011-12-08 `
  -t "^(compute_rfm_metrics|detect_anomalies|notify_completion)$" `
  -y ecommerce_daily_etl

docker compose exec airflow-scheduler airflow tasks states-for-dag-run `
  ecommerce_daily_etl manual__20111208_baseline
```

Verify the history-aware metrics:

```powershell
docker compose exec airflow-scheduler cat `
  /opt/project/data/audit/dq_metrics/dt=2011-12-08/rfm.json
docker compose exec airflow-scheduler cat `
  /opt/project/data/audit/dq_metrics/dt=2011-12-08/anomalies.json
```

Expected invariants are more important than physical Parquet filenames:

- RFM includes customers from all curated partitions up to 2011-12-08 and has
  multiple segments/recency values.
- Anomaly metrics report `threshold_status: READY`, non-zero
  `history_invoices`, and a statistical threshold.
- RFM and anomaly task timestamps overlap.
- Curated/RFM/anomaly partitions exist for 01, 02, 04, 05, 06, 07 and 08
  December; 03 December is absent by design.

### Example 5: Running Standalone PySpark Jobs (Ad-hoc Debugging)
You can invoke the PySpark transformation applications directly via `spark-submit` without Airflow:

```powershell
# Step 1: Clean raw data and write curated Parquet
docker compose exec airflow-scheduler spark-submit `
  --master spark://spark-master:7077 `
  /opt/project/scripts/pyspark_clean.py `
  --date 2011-12-09 `
  --data-root /opt/project/data

# Step 2: Calculate RFM scores & customer segmentation
docker compose exec airflow-scheduler spark-submit `
  --master spark://spark-master:7077 `
  /opt/project/scripts/pyspark_rfm.py `
  --date 2011-12-09 `
  --data-root /opt/project/data

# Step 3: Run invoice anomaly detection
docker compose exec airflow-scheduler spark-submit `
  --master spark://spark-master:7077 `
  /opt/project/scripts/pyspark_anomalies.py `
  --date 2011-12-09 `
  --data-root /opt/project/data
```

### Example 6: Re-syncing Raw Data to Docker Volume
If you re-split the raw dataset on your Windows host, sync the updated partitions into the container volume:

```powershell
docker compose up data-bootstrap
```

---

## 8. Verifying Output Data & Quality Metrics

Once execution completes, inspect the output artifacts:

### 1. View Summary Quality Metrics JSON
```powershell
# Cleaning & rejection metrics
docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=2011-12-09/clean.json

# RFM customer segmentation metrics
docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=2011-12-09/rfm.json

# Invoice anomaly detection metrics
docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=2011-12-09/anomalies.json
```

### 2. Inspect Generated Parquet Partitions
```powershell
# Curated cleaned Parquet partition
docker compose exec spark-worker-1 ls -lh /opt/project/data/curated/year=2011/month=12/day=09

# RFM analytics Parquet partition
docker compose exec spark-worker-1 ls -lh /opt/project/data/analytics/rfm_daily/dt=2011-12-09

# Quarantined rejects Parquet partition
docker compose exec spark-worker-1 ls -lh /opt/project/data/audit/rejected/dt=2011-12-09

# Flagged anomalies Parquet partition
docker compose exec spark-worker-1 ls -lh /opt/project/data/audit/anomalies/dt=2011-12-09
```

### 3. Query & Print Parquet Records Directly via Terminal
Inspect sample rows of output datasets directly inside the container using Python:

```powershell
# View sample rows from Curated Cleaned Parquet
docker compose exec airflow-scheduler python -c "import pandas as pd; df = pd.read_parquet('/opt/project/data/curated/year=2011/month=12/day=09'); print(df[['InvoiceNo', 'StockCode', 'Quantity', 'UnitPrice', 'LineTotal', 'CustomerID']].head(5))"

# View sample customer RFM segments
docker compose exec airflow-scheduler python -c "import pandas as pd; df = pd.read_parquet('/opt/project/data/analytics/rfm_daily/dt=2011-12-09'); print(df[['CustomerID', 'recency_days', 'frequency_invoices', 'monetary_value', 'rfm_segment']].head(5))"

# View detected anomalies
docker compose exec airflow-scheduler python -c "import pandas as pd; df = pd.read_parquet('/opt/project/data/audit/anomalies/dt=2011-12-09'); print(df[['InvoiceNo', 'CustomerID', 'invoice_total', 'anomaly_reason']].head(5))"
```

### 4. Resetting Output Partitions (Clean Up for Fresh Run)
To delete previously computed output without deleting raw input or restarting Docker:

```powershell
docker compose exec spark-worker-1 rm -rf `
  /opt/project/data/curated/year=2011/month=12/day=09 `
  /opt/project/data/analytics/rfm_daily/dt=2011-12-09 `
  /opt/project/data/audit/rejected/dt=2011-12-09 `
  /opt/project/data/audit/anomalies/dt=2011-12-09 `
  /opt/project/data/audit/dq_metrics/dt=2011-12-09
```

---

## 9. Running Automated Test Suites (pytest)

Run the test suite inside the `airflow-scheduler` container where all dependencies are installed:

```powershell
# Run DAG structure and integrity tests
docker compose exec airflow-scheduler pytest /opt/project/tests/test_dag_structure.py -v -o cache_dir=/tmp/.pytest_cache

# Run PySpark cleaning logic tests
docker compose exec airflow-scheduler pytest /opt/project/tests/test_pyspark_clean.py -v -o cache_dir=/tmp/.pytest_cache

# Run PySpark RFM logic tests
docker compose exec airflow-scheduler pytest /opt/project/tests/test_pyspark_rfm.py -v -o cache_dir=/tmp/.pytest_cache

# Run PySpark anomaly detection tests
docker compose exec airflow-scheduler pytest /opt/project/tests/test_pyspark_anomalies.py -v -o cache_dir=/tmp/.pytest_cache

# Run all test suites together
docker compose exec airflow-scheduler pytest /opt/project/tests -v -o cache_dir=/tmp/.pytest_cache
```

---

## 10. Common Administration Commands

```powershell
# Stop services while preserving metadata and data volumes
docker compose stop

# Restart a specific service (e.g., after modifying DAG code)
docker compose restart airflow-scheduler

# View live log streams
docker compose logs -f airflow-scheduler

# Enter interactive shell inside scheduler
docker compose exec airflow-scheduler bash

# Fully tear down containers (preserves postgres_data and pipeline_data volumes)
docker compose down

# WARNING: Only use if resetting from scratch (erases database and pipeline data)
# docker compose down -v
```

---

## 11. Troubleshooting Quick Reference

| Symptom | Probable Cause | Action |
| --- | --- | --- |
| `wait_for_raw_file` skips pipeline | Date has no transactions (e.g. Saturday or 2026 default date) | Expected on non-trading days. For test runs, specify dates between `2010-12-01` and `2011-12-09`. |
| `could not translate host name "postgres"` | PostgreSQL container is stopped or restarted | Run `docker compose up -d` to recover all dependent services. |
| Spark job fails with exit code 2 | Data quality gate failed (format error > 1% or reject > 95%) | Inspect `clean.json` and files in `audit/rejected/dt=YYYY-MM-DD/`. |
| Task hanging in running state | Spark core allocation exhausted | Check Spark UI (`http://localhost:8081`). Ensure `spark.cores.max` is set to 1 for parallel analytics jobs. |
| Spark staging directory rename error | Staging directory permission mismatch | Resolved via `spark.hadoop.fs.permissions.umask-mode=000` in Spark conf. |
| `airflow.exceptions.DagRunAlreadyExists` | A run already exists for that date with the same run ID | Pass a custom `-r "manual__<date>_<id>"` or clear tasks via `airflow tasks clear -s <date> -e <date> -y ecommerce_daily_etl`. |
