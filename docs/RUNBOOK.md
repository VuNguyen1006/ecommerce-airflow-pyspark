# Airflow + Spark Operations Runbook

This document is intended for local stack operations. Only perform operations that write or delete data after verifying the target environment, logical date, and having appropriate backups in place.

## Daily Checklist

1. Verify `docker compose ps`: PostgreSQL, webserver, scheduler, Spark Master, and Spark Workers must be in their expected running states (`airflow-init` and `data-bootstrap` are one-off tasks).
2. In the Airflow UI, inspect failed/running DAG runs, retries, and anomalous task durations.
3. Verify daily raw partition inside the named volume at `/opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv` (using `docker compose exec spark-worker-1 ...`).
4. Following successful execution, reconcile curated, RFM, anomaly outputs, and the three metrics JSON artifacts for the logical date.
5. Monitor disk utilization for Docker, PostgreSQL volume, `pipeline_data`, and logs.

## Incident Triage

| Incident | Symptoms | Initial Action |
| --- | --- | --- |
| Missing raw data for date | Validation task skipped | Confirm if the date is a non-trading day (e.g., Saturday); do not manually create empty files. |
| Corrupt or empty raw file | Validation failed / retry | Verify data source, file size, and header; recover the raw partition then rerun. |
| Cleaning DQ Gate failure | Spark exit code 2 | Inspect `clean.json` and Spark task logs; review data quality issues before bypassing rules. |
| RFM or Anomaly failure | Spark task failed | Check curated partition schema and inspect master/worker logs. |
| Lack of task parallelism | RFM and anomaly run sequentially | Check scheduler executor parallelism and Spark standalone cores allocation (`spark.cores.max`). |
| Web UI / Scheduler instability | Container unhealthy / restarting | Extract logs first; do not delete volumes to restart blindly. |

```powershell
docker compose logs --tail 300 airflow-scheduler
docker compose logs --tail 300 spark-master
docker compose logs --tail 300 spark-worker-1
docker compose logs --tail 300 spark-worker-2
```

## Retries and Reruns

Automated retries are reserved for transient failures per DAG configuration. Before clicking **Clear** or triggering tasks again, determine root causes in the task logs. Once issues are resolved, rerun for the exact logical date (`{{ ds }}`). The jobs overwrite target date partitions dynamically, but always verify output metrics and row counts post-rerun.

Never manually delete a partition currently being processed by another running task. If removing corrupted output is necessary, stop/clear the associated run, locate the partition, backup or quarantine it, then rerun.

## Backfills

1. Verify sufficient raw partitions exist across the target date range and verify free disk space.
2. Select a small date window initially (especially for anomaly detection, which relies on curated history before the snapshot day).
3. Execute backfills via Airflow UI or CLI according to the pinned version.
4. Keep `max_active_runs=1` for historical backfills; verify non-trading days are properly skipped.
5. After each window completes, verify partitions and metrics before expanding the date range.

CLI backfill example:

```powershell
docker compose exec airflow-scheduler airflow dags backfill ecommerce_daily_etl `
  --start-date 2011-12-01 --end-date 2011-12-09
```

Do not execute concurrent backfills targeting overlapping partitions.

## Backup and Restore

### PostgreSQL Backup

Metadata backups must reside outside Docker named volumes and adhere to team retention policies. Run using credentials from `.env`:

```powershell
New-Item -ItemType Directory -Force backups | Out-Null
docker compose exec -T postgres pg_dump -U <db-user> -Fc <airflow-db> `
  > backups/airflow_metadata_YYYY-MM-DD.dump
```

Replace placeholders with actual variables; do not enter plaintext passwords into shell history. Encrypt or store backups in approved locations if metadata contains sensitive values.

### Data Backup

Host `data/` only contains initial seeds and does not hold full runtime outputs. Snapshot or backup the named volume `pipeline_data` (containing raw, curated, analytics, and audit data). For example, use a temporary container mounting this volume to generate a tar archive in the host `backups/` directory. Establish raw and curated retention schedules based on audit requirements; do not use `git clean` on runtime data.

### Restore Drill

Restore drills must target isolated test stacks or occur only after service shutdown with prior approval, as restoring overwrites existing metadata. Minimum workflow:

1. Record `docker compose ps` state and create a pre-restore backup.
2. Stop Airflow services to prevent concurrent writes.
3. Restore the database dump using `pg_restore` matching the database version.
4. Start the stack, verify web UI, and check metadata consistency.
5. Log drill results: timestamp, dump identifier, operator, and verification results.

## Retention, Metadata Maintenance, and Upgrades

- Monthly: Review failed runs, retry rates, task execution durations, disk usage, and backup restore viability.
- Only run `airflow db clean` following verified backups and an approved retention window; test first on a staging stack.
- Pin Airflow, Spark, and provider versions. Upgrade workflow: backup → test image/Compose → test DAG/spark-submit → deploy to main stack → monitor → rollback if required.
- When updating DAGs or scripts: merge reviewed code, rebuild or restart affected services, verify DAG imports, and run a single logical date test. Never modify source data without backups.

## Operational Log

Maintain tickets or logs for backfills, unusual manual task clears/reruns, secret/version changes, backups/restores, and metadata cleanup. Each entry must document timestamp, operator, environment, logical dates, rationale, commands/PR references, and verification outcomes.
