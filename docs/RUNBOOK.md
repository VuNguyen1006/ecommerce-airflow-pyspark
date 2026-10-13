# Production Operations Runbook: Airflow + PySpark Stack

This runbook provides standard operating procedures (SOP), health check checklists, incident triage playbooks, and disaster recovery drills for the containerized Airflow + PySpark ETL platform.

---

## 1. System Overview & Service Endpoints

| Service | Internal Host / Port | External URL / Host Port | Purpose | Healthcheck Command |
| --- | --- | --- | --- | --- |
| **Airflow Web UI** | `airflow-webserver:8080` | `http://localhost:8080` | Pipeline monitoring, manual runs, backfills | `curl http://localhost:8080/health` |
| **Airflow Scheduler**| `airflow-scheduler:8974` | Internal | Task scheduling, heartbeat, LocalExecutor | `curl http://localhost:8974/health` |
| **PostgreSQL** | `postgres:5432` | `localhost:5432` | Airflow metadata store | `pg_isready -U airflow -d airflow` |
| **Spark Master** | `spark-master:7077` | `http://localhost:8081` | Standalone cluster master & Web UI | `curl http://localhost:8080` |
| **Spark Worker 1** | `spark-worker-1:8081` | Internal | Task executor (1 core, 1 GB RAM) | Process `/opt/spark/bin/spark-class` |
| **Spark Worker 2** | `spark-worker-2:8081` | Internal | Task executor (1 core, 1 GB RAM) | Process `/opt/spark/bin/spark-class` |

---

## 2. Daily Health Checklist

Perform this check at the start of each operational shift or after daily schedule execution:

### Step 1: Verify Container Health
Run in PowerShell from the repository root:

```powershell
docker compose ps
```
**Expected Output:**
- `postgres`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker-1`, `spark-worker-2` must have status **`Up (healthy)`** or **`Up`**.
- `airflow-init` and `data-bootstrap` must show **`Exited (0)`** (they are one-shot startup tasks).

### Step 2: Check Airflow UI Grid & Graph Views
1. Open `http://localhost:8080` and log in (default: `admin` / `.env` password).
2. Check the latest DAG run for `ecommerce_daily_etl`:
   - **Trading days (Mon–Fri, Sun):** All 7 tasks must show dark green (`success`).
   - **Non-trading days (Sat, holidays):** `wait_for_raw_file` and downstream tasks must show beige (`skipped`).
   - If any task is red (`failed`), jump immediately to **Section 4 (Incident Triage)**.

### Step 3: Verify Output Artifacts & Metrics
Check output generated for the target logical date (`$DATE = "YYYY-MM-DD"`):

```powershell
# Verify curated Parquet partition exists
docker compose exec spark-worker-1 ls -lh /opt/project/data/curated/year=2011/month=12/day=09

# Verify RFM and Anomaly analytics outputs
docker compose exec spark-worker-1 ls -lh /opt/project/data/analytics/rfm_daily/dt=2011-12-09
docker compose exec spark-worker-1 ls -lh /opt/project/data/audit/anomalies/dt=2011-12-09

# View summary JSON metrics
docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=2011-12-09/clean.json
```

### Step 4: Monitor Disk & Volume Space
```powershell
docker system df
Get-PSDrive H
```
Ensure at least 5 GB of free disk space is available for Docker volumes and log outputs.

---

## 3. Standard Operational Procedures (SOP)

### 3.1 Stack Startup & Shutdown

```powershell
# Start the full stack in background
docker compose up -d

# Check live logs for startup errors
docker compose logs -f airflow-init
docker compose logs -f airflow-scheduler

# Graceful stop without data loss
docker compose stop

# Restart a specific service (e.g. after code edit)
docker compose restart airflow-scheduler
```

### 3.2 Manual Trigger & Rerun of a Specific Date
To process or reprocess a specific date (e.g., `2011-12-05`):
1. In Airflow UI, navigate to DAG `ecommerce_daily_etl`.
2. Click **Trigger DAG w/ config**.
3. In Logical Date, enter: `2011-12-05T00:00:00+00:00`.
4. Monitor execution in Graph view.
*Note:* The pipeline utilizes `spark.sql.sources.partitionOverwriteMode=dynamic` and deterministic file paths. Rerunning a date dynamically replaces that day's partition without creating duplicates or affecting other days.

### 3.3 Historical Backfills
When catching up historical periods, execute sequentially via CLI to preserve cumulative RFM metrics and anomaly historical baselines:

```powershell
# 1. Verify raw landing partitions exist for the range
docker compose exec spark-worker-1 ls /opt/project/data/raw

# 2. Trigger backfill in small sequential chunks (e.g., 5-9 days)
docker compose exec airflow-scheduler airflow dags backfill ecommerce_daily_etl `
  --start-date 2011-12-01 `
  --end-date 2011-12-09 `
   --reset-dagruns `
  -y


# 3. Verify metrics for the final day in the range
docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=2011-12-09/clean.json
```
> [!IMPORTANT]
> The DAG defines `max_active_runs=1`. Backfill jobs run in strict chronological order. Do not launch parallel backfills with overlapping dates.

---

## 4. Incident Triage Playbooks

### Incident 1: `wait_for_raw_file` (FileSensor) Skips or Times Out
* **Symptoms:** `wait_for_raw_file` is marked `skipped`, and subsequent pipeline tasks are skipped.
* **Triage Steps:**
  1. Check the date: Saturday or UK public holiday? The UCI Online Retail store did not operate on Saturdays. An intentional skip is the **expected business behavior**.
  2. If the date **is a trading day**:
     ```powershell
     # Check if the CSV exists in the shared volume
     docker compose exec spark-worker-1 ls -la /opt/project/data/raw/dt=YYYY-MM-DD/
     ```
  3. If missing, verify if `split_raw_by_day.py` was executed on the host, or run `data-bootstrap`:
     ```powershell
     docker compose run --rm data-bootstrap
     ```

### Incident 2: `validate_raw_data` Fails (`AirflowException`)
* **Symptoms:** Task fails immediately without triggering Spark.
* **Triage Steps:**
  1. Inspect task log in Airflow Web UI.
  2. **Cause A - Empty file:** File size is 0 bytes $\rightarrow$ Source extraction error. Re-export raw partition.
  3. **Cause B - Header drift:** CSV header does not match expected 8 columns (`RAW_HEADER`). Verify CSV delimiters and BOM headers.
  4. Once corrected, click **Clear** on `validate_raw_data` in Airflow UI to retry.

### Incident 3: Spark Data Quality Gate Failure (`submit_pyspark_etl` Exit Code 2)
* **Symptoms:** Task `submit_pyspark_etl` fails with exit code `2`.
* **Root Cause:** Malformed row rate exceeded `1%` (`--max-format-error-rate`) or total reject rate exceeded `95%` (`--max-reject-rate`).
* **Triage Steps:**
  1. Inspect `clean.json` generated before the gate aborted:
     ```powershell
     docker compose exec airflow-scheduler cat /opt/project/data/audit/dq_metrics/dt=YYYY-MM-DD/clean.json
     ```
  2. Inspect quarantined records and reasons in the rejected folder:
     ```powershell
     docker compose exec spark-worker-1 ls -lh /opt/project/data/audit/rejected/dt=YYYY-MM-DD/
     ```
  3. Review whether source format changed (e.g. new date format, unescaped commas). Do not bypass thresholds without data engineering approval.

### Incident 4: Database Connection Error (`could not translate host name "postgres"`)
* **Symptoms:** Airflow CLI or container logs output `psycopg2.OperationalError: could not translate host name "postgres"`.
* **Root Cause:** Container `postgres` is stopped or container DNS resolution failed.
* **Resolution:**
  ```powershell
  # Check if postgres container is running
  docker compose ps postgres

  # Start/recover the full stack
  docker compose up -d

  # Verify postgres health
  docker compose exec postgres pg_isready -U airflow
  ```

### Incident 5: Spark Resource Starvation (Task Hanging in Running/Waiting)
* **Symptoms:** `compute_rfm_metrics` or `detect_anomalies` remains in running state for > 30 minutes without progress.
* **Triage Steps:**
  1. Check Spark Web UI at `http://localhost:8081` to view active applications and executor cores.
  2. Verify that both `spark-worker-1` and `spark-worker-2` are registered with 1 core each (Total: 2 cores).
  3. If an old orphaned Spark application holds cores:
     ```powershell
     docker compose restart spark-master spark-worker-1 spark-worker-2
     ```
  4. Ensure `SparkSubmitOperator` in DAG has `spark.cores.max: "1"` for RFM and Anomalies so both can run concurrently.

### Incident 6: SLA Miss / DAG Run Timeout
* **Symptoms:** Airflow triggers an SLA miss notification or DAG run terminates with `FAILED` after 2 hours.
* **Root Cause:** `dagrun_timeout=timedelta(hours=2)` exceeded.
* **Triage Steps:** Check task durations in Airflow UI $\rightarrow$ **Gantt** chart. Identify whether bottleneck is disk I/O, executor memory thrashing, or Docker WSL 2 CPU throttling.

---

## 5. Backup & Disaster Recovery Procedures

### 5.1 Automated PostgreSQL Metadata Backup
Airflow workflow history, connection passwords, and variables reside in PostgreSQL. Back up regularly before major updates:

```powershell
# Create local backup directory
New-Item -ItemType Directory -Force backups | Out-Null

# Backup Airflow PostgreSQL metadata
$TIMESTAMP = (Get-Date).ToString("yyyyMMdd_HHmmss")
docker compose exec -T postgres pg_dump -U airflow -Fc airflow `
  > "backups/airflow_metadata_$TIMESTAMP.dump"

# Verify dump file size
Get-Item "backups/airflow_metadata_$TIMESTAMP.dump"
```

### 5.2 Shared Volume (`pipeline_data`) Backup
The host directory `data/` only contains initial seeds. All curated Parquet and analytics outputs reside inside Docker volume `pipeline_data`.

```powershell
# Snapshot pipeline_data volume into a compressed tar archive on host
docker run --rm `
  -v pipeline_data:/source:ro `
  -v ${PWD}/backups:/backup `
  alpine:3.21 `
  tar -czf /backup/pipeline_data_snapshot_$TIMESTAMP.tar.gz -C /source .

Get-Item "backups/pipeline_data_snapshot_$TIMESTAMP.tar.gz"
```

### 5.3 Disaster Recovery / Restore Drill
Execute this procedure to restore the stack on a fresh machine or after disk corruption:

```powershell
# 1. Start fresh infrastructure
docker compose down -v  # WARNING: Deletes local volumes
docker compose up -d postgres

# 2. Wait for PostgreSQL to be healthy
docker compose exec postgres pg_isready -U airflow

# 3. Restore metadata database
docker compose exec -T postgres pg_restore -U airflow -d airflow --clean --if-exists `
  < "backups/airflow_metadata_<TIMESTAMP>.dump"

# 4. Restore shared data volume
docker run --rm `
  -v pipeline_data:/target `
  -v ${PWD}/backups:/backup `
  alpine:3.21 `
  tar -xzf /backup/pipeline_data_snapshot_<TIMESTAMP>.tar.gz -C /target

# 5. Start remaining services
docker compose up -d
docker compose ps
```

---

## 6. Maintenance & Retention Policy

1. **Log Cleanup:**
   Airflow writes task logs to `./logs`. To prevent disk exhaustion, prune logs older than 30 days:
   ```powershell
   Get-ChildItem -Path ./logs -Recurse -File | `
     Where-Object { $_.LastWriteTime -lt (Get-Date).AddDays(-30) } | `
     Remove-Item -Force
   ```
2. **Database Pruning (`airflow db clean`):**
   Run monthly to purge historical task instances older than 60 days:
   ```powershell
   docker compose exec airflow-scheduler airflow db clean --clean-before-timestamp (Get-Date).AddDays(-60).ToString("yyyy-MM-dd") --yes
   ```
3. **Version Pinning:**
   Airflow (`2.10.5`), PySpark (`3.5.5`), OpenJDK (`17`), and PostgreSQL (`16.6-alpine`) are explicitly pinned in `docker-compose.yml` and `Dockerfile`. Never use `latest` tags in production.
