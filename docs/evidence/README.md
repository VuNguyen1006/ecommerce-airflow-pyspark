# Pipeline execution evidence

This folder contains the evidence needed to review the successful Airflow pipeline execution and automated tests.

| File | Purpose |
| --- | --- |
| [Airflow Graph View](airflow-dag-success-2011-12-09-hd.png) | Actual UI screenshot showing the workflow and successful task states. |
| [dag-run.log](dag-run.log) | Execution log confirming seven successful tasks and final DAG success. |
| [pytest.log](pytest.log) | Test output confirming 111 passed tests. |

## Airflow Graph View

![Successful Airflow DAG for logical date 2011-12-09](airflow-dag-success-2011-12-09-hd.png)

Green borders and status markers indicate success. The workflow branches into concurrent RFM and anomaly jobs after cleaning, then joins at `notify_completion`.

## Recorded validation

| Item | Value |
| --- | --- |
| Validation date | 2026-10-18 |
| Source branch | `feature/full-orchestration` |
| Source commit before evidence updates | `ca4ee630c87f58186fba324dc315d9e1b5bdc361` |
| Environment | Airflow 2.10.5, PySpark 3.5.5, Docker, two Spark workers |
| DAG | `ecommerce_daily_etl` |
| Logical date | `2011-12-09T00:00:00+00:00` |
| Run ID | `backfill__2011-12-09T00:00:00+00:00` |
| Outcome | 7 successful tasks, 0 failed, 0 skipped |
| Automated tests | 111 passed, 0 failures, 0 errors |

The submitted execution log records the initial validation run, which took 32.18 seconds. The same logical date was subsequently rerun successfully for screenshot capture; its duration may differ. The logical date identifies historical data, rather than the actual execution date.

## Verified outputs

The demo day contained 1,632 raw rows: 605 were accepted and 1,027 rejected, with zero format errors. After loading the preceding transaction history, the full curated dataset contained 391,150 rows. The RFM snapshot covered 4,334 customers, and the anomaly job flagged one of the day's 41 invoices.

Detailed JSON metrics, task timestamps, Parquet schema checks, and JUnit XML are included in the [runtime validation logs](../../logs/runtime-validation/), including the [supplementary evidence](../../logs/runtime-validation/extra-evidence/). This submission includes a snapshot of the runtime logs alongside the concise evidence in this folder. The `/logs/` ignore rule remains in place for newly generated files; the selected snapshot files are explicitly tracked.

For environment setup and execution commands, see [SETUP.md](../SETUP.md). The presentation is maintained separately by the project team.
