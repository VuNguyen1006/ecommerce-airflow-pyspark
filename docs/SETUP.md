# Airflow + Spark Environment Setup

This document guides the setup of the development environment on Windows using Docker Desktop. There is no need to install Airflow, Spark, or Java directly on Windows.

> **Target Configuration:** Following end-to-end testing, update the **E2E Verification** section with actual image tags, URLs, and runtime verification logs.

## Prerequisites

- Windows 10/11 64-bit, Docker Desktop with WSL 2 backend; Git and VS Code.
- Recommended resources: 4 CPUs, 8 GB RAM allocated to Docker, and several GB of free disk space.
- The repository must contain `data/data.csv` (UCI Online Retail dataset).

```powershell
docker version
docker compose version
git status
```

## Secrets Configuration

At the repository root, create the local configuration:

```powershell
Copy-Item .env.example .env
git check-ignore .env
```

Replace all template placeholder values in `.env` with strong passwords and keys. `.env` must never be committed to Git. `.env.example` defines the canonical variable names for PostgreSQL, Airflow, and Web UI ports.

## Prepare Daily Raw Partitions

Airflow reads raw partitions by logical date from the shared named volume `pipeline_data`:

```text
/opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv
```

On the host machine, split the source CSV once:

```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
```

Or prepare a smaller test window:

```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw `
  --start-date 2011-12-01 --end-date 2011-12-09
```

This script only partitions raw data and writes `_manifest.json`; no cleaning is performed. When Docker Compose starts, `data-bootstrap` copies `data/data.csv` and `data/raw/` from the host into the shared named volume `pipeline_data`, where Airflow and Spark read and write. Days without transactions (e.g., Saturdays) have no folder; the DAG intentionally skips these days per project policy.

## Launching the Stack

```powershell
docker compose config
docker compose up -d --build
docker compose ps
docker compose logs -f airflow-init
```

Target services: `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker-1`, `spark-worker-2`, and `data-bootstrap`. `airflow-init` and `data-bootstrap` are one-off setup jobs whose status completes with code 0 (`Exited (0)`).

Airflow UI is exposed at `http://localhost:8080` (credentials in `.env`). If any service fails to start, inspect the logs:

```powershell
docker compose logs --tail 300 airflow-scheduler
docker compose logs --tail 300 spark-master
docker compose logs --tail 300 spark-worker-1
docker compose logs --tail 300 spark-worker-2
```

## Verifying Connections and Shared Storage

After bootstrap, verify `spark_default` connection and the shared volume:

```powershell
docker compose exec airflow-scheduler airflow connections get spark_default
docker compose exec spark-worker-1 sh -lc "ls -la /opt/project/data"
docker compose exec airflow-scheduler sh -lc "ls -la /opt/project/scripts"
```

`spark_default` must point to `spark://spark-master:7077`. Both Airflow drivers and Spark workers must see `/opt/project/data` from `pipeline_data`. Never pass Windows host paths (such as `D:\...`) to Spark jobs.

## Running the DAG

When `ecommerce_daily_etl` appears in the Airflow UI:

1. Verify there are no DAG import errors.
2. Trigger a logical date matching an existing raw partition (e.g., `2011-12-09`).
3. Monitor `validate_raw_data` followed by `submit_pyspark_etl`.
4. Confirm `compute_rfm_metrics` and `detect_anomalies` execute concurrently in Grid and Graph views.
5. Verify output files and metrics:

```powershell
docker compose exec spark-worker-1 sh -lc "find /opt/project/data/curated -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker-1 sh -lc "find /opt/project/data/analytics/rfm_daily -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker-1 sh -lc "find /opt/project/data/audit/anomalies -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker-1 sh -lc "find /opt/project/data/audit/dq_metrics -maxdepth 4 -type f 2>/dev/null"
```

## Common Administration Commands

```powershell
# Stop services while preserving named volumes (PostgreSQL and pipeline_data)
docker compose down

# Restart the stack
docker compose up -d

# Check service status
docker compose ps
```

Do not use `docker compose down -v` during standard operations, as it deletes PostgreSQL metadata and `pipeline_data` volumes.

## Troubleshooting

| Issue | Verification | Resolution |
| --- | --- | --- |
| Web UI inaccessible | `docker compose ps`, inspect init/webserver logs | Wait for init completion; verify ports and `.env` settings. |
| DAG not visible in UI | Check Airflow import errors; verify `dags/` volume mount | Fix Python import/syntax; do not manually copy files into container. |
| Spark submit fails | Check `spark_default` connection and master/worker logs | Verify master URL, network DNS resolution, and Spark client libraries. |
| Executor cannot find data | Run `ls /opt/project/data` in Airflow and workers | Verify `pipeline_data` mount and `data-bootstrap` execution. |
| Validation fails | Check raw file existence, header structure, file size | Re-generate daily raw partitions; do not bypass validation. |

## E2E Verification Record

Record actual verification details here: Airflow/Spark image tags, web UI screenshots, DAG run IDs for happy-path execution, parallelism verification, and backfill execution proofs.
