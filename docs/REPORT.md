# Technical Design & Execution Report: E-commerce ETL with Airflow & PySpark

## 1. Problem Statement & Objectives

### 1.1 Problem Statement
The objective of this project is to build an enterprise-grade, daily batch ETL pipeline for the **UCI Online Retail** dataset (~541,909 transactions spanning December 2010 to December 2011). The dataset represents transnational transactions for a UK-based online retail business selling unique all-occasion giftware.

In raw form, the data suffers from real-world data quality issues:
- **Missing customer identities:** ~25% of rows lack a `CustomerID` (guest checkouts).
- **Cancellations & negative quantities:** Invoices prefixed with `C` represent returns or cancelled transactions.
- **Non-product overhead lines:** Postage fees (`POST`, `DOT`), manual adjustments (`M`), bank charges, and Amazon seller fees (`AMAZONFEE`) carrying extreme monetary amounts that skew sales metrics.
- **Malformed & irregular records:** Corrupted rows, unparseable dates, zero/negative unit prices, and non-ASCII characters.
- **Irregular business calendar:** 69 days in the year have zero transactions (Saturdays, bank holidays, and Christmas periods), which must not trigger false pipeline alerts.

### 1.2 Core Design Objectives
1. **Decoupling of Concerns:** Apache Airflow acts strictly as the **orchestration plane** (scheduling, dependencies, SLA monitoring, retries, alerting), while Apache Spark / PySpark acts as the **compute plane** (distributed transformations, schema enforcement, metrics calculation).
2. **Guaranteed Idempotency:** Any daily run or historical backfill executed multiple times for date `T` must produce identical, deterministic results without duplicating records or corrupting adjacent days.
3. **Defense-in-Depth Data Quality Gates:** Corrupted or invalid records must never be dropped silently; they must be classified, counted, quarantined with explicit rejection reasons, and subjected to automated pass/fail thresholds.
4. **Production Maintainability:** The entire environment must run reliably on containerized infrastructure (Docker Desktop on Windows with WSL 2 backend) with persistent storage, zero external cloud dependencies, and full test automation.

---

## 2. System Architecture & Infrastructure

### 2.1 Infrastructure Overview
The stack is fully containerized using **Docker Compose** across a unified bridge network (`etl-network`):

```text
Host (Windows / PowerShell)
  └── Docker Desktop (WSL 2 backend)
        ├── postgres (16.6-alpine)           Airflow metadata database (persistent volume: postgres_data)
        ├── airflow-webserver (2.10.5)       Airflow Web UI & administration (port 8080)
        ├── airflow-scheduler (2.10.5)       Workflow scheduling & LocalExecutor engine
        ├── spark-master (3.5.5)             Spark Standalone Master (port 7077, Web UI 8081)
        ├── spark-worker-1 (3.5.5)           Spark Worker 1 (1 core, 1 GB RAM)
        ├── spark-worker-2 (3.5.5)           Spark Worker 2 (1 core, 1 GB RAM)
        └── data-bootstrap (alpine:3.21)     One-shot container seeding raw data into pipeline_data
```

### 2.2 Storage Model & Data Lake Layout
Rather than introducing a heavy Hadoop HDFS cluster or requiring cloud credentials (AWS S3 / GCP GCS), the system utilizes a Docker shared named volume **`pipeline_data`** mounted at `/opt/project/data` across all Airflow and Spark services.

The storage structure follows the **Medallion / Layered Data Architecture**:

```text
/opt/project/data/
├── raw/                                                # Landing Zone
│   └── dt=YYYY-MM-DD/transactions.csv
├── curated/                                            # Silver / Curated Layer
│   └── year=YYYY/month=MM/day=DD/part-*.parquet
├── analytics/                                          # Gold / Analytics Layer
│   └── rfm_daily/dt=YYYY-MM-DD/part-*.parquet
└── audit/                                              # Quality & Compliance Layer
    ├── rejected/dt=YYYY-MM-DD/part-*.parquet           # Quarantined bad records
    ├── anomalies/dt=YYYY-MM-DD/part-*.parquet          # Flagged high-value / statistical anomalies
    └── dq_metrics/dt=YYYY-MM-DD/                       # Summary JSON metrics
        ├── clean.json
        ├── rfm.json
        └── anomalies.json
```

### 2.3 Spark Execution Mode
* **Deploy Mode:** Spark jobs are submitted using **Client Deploy Mode** (`deploy-mode: client`).
* **Connection Configuration:** Pre-configured in Airflow metadata as `spark_default` (`spark://spark-master:7077`).
* **Rationale:** In Client Mode, the Spark Driver process runs directly inside the Airflow scheduler/worker container where `SparkSubmitOperator` executes. This allows Airflow to capture driver stdout/stderr logs in real-time within the Airflow task log UI while distributing executor workload to `spark-worker-1` and `spark-worker-2`.

---

## 3. Data Pipeline Stages & Transformation Logic

### 3.1 Step 0: Partitioning the Raw Landing Zone (`split_raw_by_day.py`)
- **Action:** Reads the raw monolith CSV `data/data.csv` (encoded in ISO-8859-1 with potential BOM headers) and partitions it into daily landing files: `data/raw/dt=YYYY-MM-DD/transactions.csv`.
- **Design Decision:** No data cleansing or filtering is performed at this stage. Raw landing partitions preserve original fidelity. Days without transactions produce no folder.

### 3.2 Step 1: Pre-execution Validation & Sensing
- **Sensor Polling (`wait_for_raw_file`):** Uses Airflow's `FileSensor` in `reschedule` mode (`poke_interval=15s`, `timeout=100s`, `soft_fail=True`). If the partition does not exist (e.g. non-trading Saturday), the sensor softly skips without consuming compute slots.
- **Integrity Validation (`validate_raw_data`):** Validates that the file is non-empty, verifies the exact 8-column header matches `RAW_HEADER`, and checks that data rows exist. Pushes file metadata (`filename`, `size_bytes`, `path`) to **XCom** for downstream reporting.

### 3.3 Step 2: Data Cleaning & Curation (`pyspark_clean.py`)

#### Why Data Cleaning is Necessary:
Raw e-commerce transaction streams contain noise, operational entries, and accounting adjustments that would otherwise corrupt downstream RFM customer segmentation and statistical anomaly baselines.

#### Cleaning Rules & Rejection Hierarchy:
Each row is evaluated through a strict cascade of rules. When a record fails a rule, it is assigned that specific `reject_reason` and routed to the quarantine dataset:

| Rejection Reason | Condition / Detection | Justification & Impact |
| --- | --- | --- |
| `malformed_row` | Row fields mismatch or unparseable delimiters (`_corrupt_record`) | Corrupted export lines that cannot be processed. |
| `invalid_invoice_date` | `InvoiceDate` fails format `yyyy-MM-dd HH:mm` | Unparseable timestamp prevents daily cohort assignment. |
| `date_partition_mismatch` | Parsed date does not match partition `dt` | Cross-partition leakage from source extract. |
| `missing_invoice_no` | `InvoiceNo` is null or empty | Transaction cannot be identified or grouped. |
| `missing_customer_id` | `CustomerID` is null or whitespace | Guest checkout. Represents real revenue, but cannot be tied to a customer for RFM analysis (~25% of raw records). |
| `invalid_customer_id` | `CustomerID` contains non-digit characters | Corrupted customer identifier. |
| `cancelled_invoice` | `InvoiceNo` starts with `C` or `c` | Customer return / cancellation. Negative quantities are excluded from positive sales aggregation. |
| `adjustment_invoice` | `InvoiceNo` starts with `A` or `a` | Bad debt adjustments and bookkeeping balances. |
| `missing_stock_code` | `StockCode` is null or whitespace | Product code missing; inventory item untraceable. |
| `non_positive_quantity` | `Quantity <= 0` | Zero or negative volume on non-cancelled orders. |
| `non_positive_unit_price` | `UnitPrice <= 0.0` | Free samples, inventory write-offs, or accounting giveaways. |
| `non_product_code` | `StockCode` in `POST`, `DOT`, `M`, `AMAZONFEE`, `BANK CHARGES`, `D`, `S` | Shipping fees, manual adjustments, and seller commissions. These carry extreme single-line values (up to £8,142) that distort basket averages. |
| `duplicate_row` | Identical duplicate across all 8 columns | Double-submitted transactions removed within the partition. |

#### Financial Precision:
* Prices and totals are represented as exact decimals: `UnitPrice` as `DecimalType(10, 3)` and calculated `LineTotal = Quantity * UnitPrice` as `DecimalType(18, 3)`. Floating-point types (`float`, `double`) are avoided to prevent rounding inaccuracies in financial accounting.

#### Data Quality Gate:
* **Format Error Threshold:** Fails if malformed/unparseable records exceed `1%` (`--max-format-error-rate 0.01`).
* **Reject Threshold:** Fails if total rejections exceed `95%` (`--max-reject-rate 0.95`).
* If the gate fails, the job exits with **code 2**, terminating the Spark step and preventing corrupted data from being written.

### 3.4 Step 3: Analytics Layer (Concurrent Fan-out)

#### 1. Daily RFM Customer Segmentation (`pyspark_rfm.py`)
- **Historical Scope:** Reads all curated history strictly up to the snapshot date: `InvoiceDay <= snapshot_date`.
- **Metrics Computation:**
  - **Recency ($R$):** Days elapsed since the customer's most recent order: `datediff(snapshot_date, max(InvoiceDay))`.
  - **Frequency ($F$):** Total count of distinct invoices: `countDistinct(InvoiceNo)`.
  - **Monetary ($M$):** Lifetime cumulative spend: `sum(LineTotal)`.
- **Scoring via Cumulative Distribution:** Uses `cume_dist()` across quintiles (scores 1 to 5) rather than `ntile()`. This ensures customers with identical metric values always receive the exact same score. Recency ranks descending (recent purchases receive score 5).
- **Segment Mapping:**
  - **Champions:** $R \ge 4, F \ge 4$ (Recent, frequent buyers with top spend).
  - **Loyal:** $R \ge 3, F \ge 4$ (Consistent repeat customers).
  - **New or Promising:** $R \ge 4, F \le 2$ (Recent first-time or second-time buyers).
  - **At Risk:** $R \le 2, F \ge 3$ (Previously frequent customers who haven't purchased recently).
  - **Lost:** $R \le 2, F \le 2$ (Infrequent customers lapsed long ago).
  - **Needs Attention:** Intermediate scoring combinations.
  - **Flags:** `is_high_value` ($F \ge 4 \land M \ge 4$), `is_inactive` ($Recency > 90\text{ days}$).

#### 2. Invoice Anomaly Detection (`pyspark_anomalies.py`)
- **Unit of Analysis:** Total invoice spend: $\sum \text{LineTotal}$ per `InvoiceNo`.
- **Historical Baseline:** Calculates the baseline mean ($\mu$) and standard deviation ($\sigma$) strictly from curated invoices *preceding* the snapshot date (`InvoiceDay < snapshot_date`). This prevents a massive invoice on the current day from inflating its own detection threshold.
- **Dual Flagging Rules:**
  1. **Statistical 3-Sigma Rule:** $\text{InvoiceTotal} > \mu + 3\sigma$.
  2. **Fixed Business Ceiling Rule:** $\text{InvoiceTotal} > £5,000$.
- **Interpretation:** Flagged records serve auditing and accounting oversight; they highlight wholesale purchases or large commercial orders rather than fraudulent attacks.

### 3.5 Step 4: Run Summary & Observability (`notify_completion`)
- **Execution:** Runs with `trigger_rule=TriggerRule.ALL_DONE` to execute even if upstream tasks fail.
- **Fail-Fast Integrity:** Explicitly checks upstream task states. If any upstream task failed, `notify_completion` logs the failure details and raises an `AirflowException` rather than concealing errors.
- **XCom Integration:** Pulls `raw_validation` metadata from XCom to report landing file size and record counts.
- **Metrics Aggregation:** Reads JSON artifacts (`clean.json`, `rfm.json`, `anomalies.json`) and prints a comprehensive execution dashboard directly to the task logs.

---

## 4. Airflow DAG Architecture & Task Graph

### 4.1 Workflow Visual Diagram

```mermaid
graph TD
    start([start_pipeline: EmptyOperator]) --> wait[wait_for_raw_file: FileSensor]
    wait --> validate[validate_raw_data: PythonOperator]
    validate --> clean[submit_pyspark_etl: SparkSubmitOperator]
    clean --> rfm[compute_rfm_metrics: SparkSubmitOperator]
    clean --> anomaly[detect_anomalies: SparkSubmitOperator]
    rfm --> notify([notify_completion: PythonOperator])
    anomaly --> notify

    classDef op fill:#2563eb,stroke:#1d4ed8,stroke-width:2px,color:#fff;
    classDef spark fill:#d97706,stroke:#b45309,stroke-width:2px,color:#fff;
    classDef check fill:#059669,stroke:#047857,stroke-width:2px,color:#fff;
    class start,notify check;
    class wait,validate op;
    class clean,rfm,anomaly spark;
```

### 4.2 Operator Specification Matrix

| Task ID | Operator Class | Resource Allocation | Trigger Rule / Retries | Responsibility |
| --- | --- | --- | --- | --- |
| `start_pipeline` | `EmptyOperator` | Minimal | Default / 2 retries | Logical entry point for the daily run. |
| `wait_for_raw_file` | `FileSensor` | `reschedule` mode | `soft_fail=True` / 2 retries | Polls for `/opt/project/data/raw/dt={{ ds }}/transactions.csv` (`poke_interval: 15s`, `timeout: 100s`). |
| `validate_raw_data` | `PythonOperator` | Python runtime | Default / 2 retries | Verifies file size, header schema, and rows; pushes metadata dict to XCom. |
| `submit_pyspark_etl` | `SparkSubmitOperator` | 2 cores max, 512 MB RAM | Default / 2 retries | Executes `pyspark_clean.py`, enforces schema, writes Silver Parquet and rejects. |
| `compute_rfm_metrics` | `SparkSubmitOperator` | 1 core max, 512 MB RAM | Default / 2 retries | Concurrently runs `pyspark_rfm.py`, calculates customer scores & segments. |
| `detect_anomalies` | `SparkSubmitOperator` | 1 core max, 512 MB RAM | Default / 2 retries | Concurrently runs `pyspark_anomalies.py`, flags statistical & high-value outliers. |
| `notify_completion` | `PythonOperator` | Python runtime | `ALL_DONE` / **0 retries** | Pulls XCom metadata, aggregates 3 JSON metrics files, asserts pipeline success. |

### 4.3 Task Concurrency & Resource Planning
- Total cluster capacity: 2 worker nodes $\times$ 1 core = **2 Spark cores**.
- Step 1 (Clean) uses **2 cores** for full partition throughput.
- Step 2 (Analytics) splits execution: RFM requests **1 core** and Anomalies requests **1 core**. Both run **in parallel** without queueing.
- **SLA & Timeouts:** Configured with `sla=timedelta(hours=1)`, `execution_timeout=timedelta(hours=2)` per task, and `dagrun_timeout=timedelta(hours=2)` at DAG level.

---

## 5. Idempotency, Retries & Backfill Strategy

### 5.1 Why Partition by `year=YYYY/month=MM/day=DD`?
The business requirement mandates monthly aggregation, but Airflow executes daily batches. If data were partitioned only by `year=YYYY/month=MM`, Spark's `overwrite` mode for day `2011-12-09` would wipe out all previous days in December (`2011-12-01` to `2011-12-08`).

**Solution:**
1. The curated layer is partitioned hierarchically by `year`, `month`, and `day`.
2. Spark is configured with `spark.sql.sources.partitionOverwriteMode=dynamic`.
3. Overwriting a daily run updates **only** the `day=DD` partition, leaving all other days in the month untouched.

### 5.2 Deterministic Historical Backfills
- All jobs derive dates strictly from the CLI argument `--date {{ ds }}` passed from Airflow's logical execution date.
- No system wall-clock timestamps (`datetime.now()`, `current_date()`) are used in filtering or Recency calculation.
- DAG parameter `max_active_runs=1` enforces that backfills process chronologically day-by-day. This guarantees that Anomaly detection and RFM always read complete historical curated partitions.

---

## 6. Verification Status & Test Suite

The codebase is backed by automated tests under `tests/`:

| Test Suite | Target | Scope | Verification Outcome |
| --- | --- | --- | --- |
| `test_split_raw_by_day.py` | `split_raw_by_day.py` | CSV parsing, BOM handling, leap years, non-trading days | 14 passed |
| `test_pyspark_clean.py` | `pyspark_clean.py` | Parsing, rejection rules, DQ gate, output and CLI checks | 51 passed |
| `test_pyspark_rfm.py` | `pyspark_rfm.py` | Cumulative distribution, segment definitions, inactive flags | 26 passed |
| `test_pyspark_anomalies.py` | `pyspark_anomalies.py` | Pre-snapshot historical baseline, 3-sigma thresholds | 17 passed |
| `test_dag_structure.py` | `ecommerce_etl_dag.py` | Task dependencies, Spark connection, logical date, run settings | 3 passed |

### 6.1 Canonical Recorded Execution Evidence

On 2026-10-18, the Docker environment ran the complete test suite: **111 passed**, with zero failures or errors. A historical Airflow backfill for logical date **2011-12-09** then completed in **32.18 seconds**, with **all seven tasks successful** and no failed or skipped tasks. RFM and anomaly detection ran concurrently after cleaning.

![Airflow Graph View showing the successful 2011-12-09 backfill](evidence/airflow-dag-success-2011-12-09-hd.png)

The screenshot uses Airflow's Left -> Right graph layout. Green borders and status markers indicate success. The logical date refers to the historical data partition, while the validation date is the actual execution date.

The run produced **605 clean rows** from 1,632 raw rows. The complete curated history contained **391,150 rows**, the RFM snapshot covered **4,334 customers**, and the anomaly job flagged **one invoice**. The output Parquet datasets were read back and their row counts and schemas were checked against the job metrics.

See the [execution evidence index](evidence/README.md) for the run ID, environment, and verified output summary. The submitted evidence consists of the screenshot above, the [Airflow execution log](evidence/dag-run.log), and the [test console output](evidence/pytest.log). A [runtime log snapshot](../logs/README.md) includes the additional diagnostics and the subsequent successful rerun.

### 6.2 Supplementary History-Aware Backfill Experiment

The following evidence was recorded on 2026-10-17 with Airflow 2.10.5 and
Spark 3.5.5 on Docker Desktop:

- Automated suite: **111 passed**, with two non-blocking OpenLineage
  deprecation warnings.
- Initial DagRun `manual__20111208_full_v1`: all seven tasks succeeded.
- RFM and anomaly initially started at 13:31:21 UTC and overlapped for about
  17 seconds, proving concurrent dispatch after cleaning.
- Backfill 2011-12-01 through 2011-12-07 completed with seven successful
  DagRuns, zero failed/deadlocked tasks, and an expected no-data skip on
  2011-12-03.
- Six data days produced curated, RFM and anomaly partitions; together with the
  existing 2011-12-08 run, partitions exist for 01, 02, 04, 05, 06, 07 and 08.
- Only `compute_rfm_metrics`, `detect_anomalies` and `notify_completion`
  were cleared for 2011-12-08. RFM and anomaly restarted together at
  17:00:49.989 UTC and both succeeded.

The history-aware 2011-12-08 metrics were:

| Metric | Before history | After backfill |
| --- | ---: | ---: |
| RFM customers | 105 | 590 |
| RFM invoices | 113 | 735 |
| RFM revenue (GBP) | 50,090.70 | 328,057.42 |
| Average recency (days) | 0.00 | 3.02 |
| RFM segments | Champions: 105 | Champions: 291; Loyal: 94; At Risk: 205 |
| Anomaly history invoices | 0 | 622 |
| Threshold status | INSUFFICIENT_HISTORY | READY |
| Statistical threshold (GBP) | unavailable | 2,849.42089074024 |
| Anomalies on 2011-12-08 | 1 | 2 |

The two final anomaly rows were invoice 581457 (GBP 10,363.82, above both
statistical and fixed thresholds) and invoice 581375 (GBP 3,599.40, above the
statistical threshold). This demonstrates that historical backfill materially
changes the analytics while leaving the 2011-12-08 cleaned partition unchanged.

The reproducible procedure is documented in
[SETUP.md](SETUP.md#example-4a-reproduce-the-history-aware-rfm-and-anomaly-experiment).
