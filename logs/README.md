# Runtime log snapshot

This folder contains the runtime logs collected during local validation on 2026-10-18. The concise submission evidence and screenshot are indexed in [docs/evidence](../docs/evidence/README.md).

| Folder | Contents |
| --- | --- |
| `runtime-validation/` | Docker setup, Spark installation check, history load, 111-test result, DAG execution and rerun, and output verification. |
| `runtime-validation/extra-evidence/` | Detailed JSON metrics, task states, Parquet schema checks, and JUnit test results. |
| `dag_id=ecommerce_daily_etl/` | Airflow task logs from the historical DAG execution. |
| `scheduler/` | Scheduler and DAG parsing log snapshot. |
| `dag_processor_manager/` | DAG processor manager log snapshot. |

The initial recorded run completed seven tasks successfully in 32.18 seconds. A subsequent rerun for screenshot capture also completed seven tasks successfully in 37.55 seconds. Both runs processed logical date `2011-12-09`.

The selected regular files are explicitly tracked for this submission. The `/logs/` rule in `.gitignore` continues to exclude new runtime files; Airflow may append to the tracked files when the local stack remains running. Runtime-only `latest` links are not part of the snapshot. Credentials remain in the ignored `.env` file.
