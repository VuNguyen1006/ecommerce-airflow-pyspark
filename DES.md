# Mô tả kỹ thuật dự án E-commerce Airflow + PySpark

## 1. Phạm vi tài liệu

Tài liệu này mô tả trạng thái repository trên nhánh
**feature/full-orchestration** tại ngày 2026-10-18. Nội dung gồm:

- cây thư mục source hiện tại và vai trò của từng file/folder;
- các thành phần Docker, Airflow, PostgreSQL và Spark;
- data contract từ raw đến curated, RFM, anomaly và audit;
- thứ tự code được khởi chạy từ lúc dựng stack đến khi DAG kết thúc;
- các nhánh success, skip, failure, retry, rerun và backfill;
- trạng thái kiểm thử/E2E đã được xác nhận.

Có ba loại nội dung trong workspace cần phân biệt:

1. **Source được Git quản lý**: code pipeline, tests và tài liệu chính.
2. **Runtime/local artifacts bị Git ignore**: .env, logs, raw partitions,
   Python caches và output Spark.
3. **Tài liệu local chưa được repository chính track**:
   airflow_subject.docx và slide_bigdata/.

## 2. Cây thư mục tổng thể

~~~text
ecommerce-airflow-pyspark/
├── .git/                              Git metadata của repository chính
├── .pytest_cache/                     cache pytest local, bị Git ignore
├── .env                               secrets/cấu hình máy local, bị Git ignore
├── .env.example                       mẫu biến môi trường không chứa secret thật
├── .gitattributes                     quy tắc line ending và file binary
├── .gitignore                         quy tắc loại runtime data/secrets/cache
├── README.md                          giới thiệu, kiến trúc và quick start
├── DES.md                             tài liệu mô tả kỹ thuật này
├── airflow_subject.docx               đề bài local, chưa được Git track
├── docker-compose.yml                 định nghĩa toàn bộ stack Docker
│
├── dags/
│   ├── .gitkeep                       giữ folder trong Git
│   ├── __pycache__/                   bytecode tạo khi Python import DAG, bị ignore
│   └── ecommerce_etl_dag.py           DAG production ecommerce_daily_etl
│
├── data/
│   ├── data.csv                       UCI Online Retail source, được Git track
│   ├── raw/                           305 daily raw partitions local, bị ignore
│   │   ├── _manifest.json             thống kê lần chia raw
│   │   ├── _rejected/                 raw rows có ngày không parse được, nếu có
│   │   └── dt=YYYY-MM-DD/
│   │       └── transactions.csv
│   └── curated/
│       └── .spark-staging-*/          artifact host từ lần Spark lỗi cũ, bị ignore
│
├── docker/
│   ├── .gitkeep
│   └── airflow/
│       ├── Dockerfile                 image Airflow + Java + Spark client
│       ├── requirements.txt           provider Spark, PySpark và pytest
│       └── init-airflow.sh            migrate DB, tạo admin/connections
│
├── docs/
│   ├── .gitkeep
│   ├── SETUP.md                       cài đặt, chạy, backfill, tái lập thí nghiệm
│   ├── REPORT.md                      thiết kế và bằng chứng nghiệm thu
│   ├── RUNBOOK.md                     vận hành, sự cố, backup, retention
│   ├── evidence/
│   │   ├── README.md                   chỉ mục bằng chứng E2E chuẩn
│   │   ├── airflow-dag-success-2011-12-09-hd.png
│   │   ├── dag-run.log                 log backfill thành công
│   │   └── pytest.log                  log 111 tests thành công
│   └── profiling/
│       └── data_profiling.ipynb       EDA và cơ sở cho cleaning/analytics rules
│
├── logs/                              Airflow logs bind-mount ra host
│   ├── README.md                       phạm vi snapshot logs đã chọn lọc
│   ├── dag_id=.../                    task logs theo DAG/run/task/attempt
│   ├── dag_processor_manager/         log parse/serialize DAG
│   ├── runtime-validation/             metrics, schema, JUnit và E2E evidence
│   └── scheduler/                     scheduler logs
│
├── latex/
│   ├── README.md                       yêu cầu và lệnh build report
│   ├── main.tex                        source report toàn bộ project
│   └── figures/                        sơ đồ Airflow/Spark dùng trong report
│
├── scripts/
│   ├── .gitkeep
│   ├── __pycache__/                   bytecode local của các Spark jobs, bị ignore
│   ├── split_raw_by_day.py            chia data.csv thành raw partitions
│   ├── pyspark_clean.py               raw CSV -> curated/rejected/clean metrics
│   ├── pyspark_rfm.py                 curated history -> daily RFM
│   └── pyspark_anomalies.py           curated history -> invoice anomalies
│
├── tests/
│   ├── .gitkeep
│   ├── __pycache__/                   bytecode local của pytest, bị ignore
│   ├── test_split_raw_by_day.py       tests raw splitter
│   ├── test_pyspark_clean.py          tests cleaning/DQ/idempotency
│   ├── test_pyspark_rfm.py            tests RFM/segments/history
│   ├── test_pyspark_anomalies.py      tests thresholds/flags/history
│   └── test_dag_structure.py          tests DAG graph/config/templates
│
└── slide_bigdata/                     nested Git project local, chưa được track
    ├── .git/                           metadata Git riêng của slide project
    ├── .ipynb_checkpoints/
    │   └── airflow_spark_lecture-checkpoint.ipynb
    ├── __pycache__/                    bytecode của helper local
    ├── airflow_spark_lecture.ipynb     slide notebook RISE
    ├── airflow_spark_lecture.css       CSS giao diện slide
    ├── Big_Data___G4___Report.pdf      báo cáo PDF của nhóm
    ├── requirements.txt                notebook/RISE/widgets/matplotlib
    ├── hướng-dẫn-xem-slide.txt         cách mở slide bằng Jupyter + Alt+R
    ├── live_airflow_helper.py          helper demo ghi DAG/log và render HTML
    ├── dags/
    │   └── first_dag.py                DAG minh họa hai task, không phải DAG E2E
    ├── logs/dag_processor/
    │   └── first_dag.py.*.log          các lần parse DAG demo do helper tạo
    └── assets/
        ├── airflow_logo.{png,svg}
        ├── conductor.{png,svg}
        ├── slide_03_etl.png
        ├── slide_09_dag_base.svg
        ├── slide_09_dag_cycle_overlay.svg
        ├── slide_10_dag_compact.svg
        ├── slide_10_dag_processor.svg
        ├── slide_11_dag_tasks.svg
        ├── slide_19_xcom.svg
        ├── slide_36_pipeline.svg
        ├── slide_39_airflow3.png
        ├── slide_42_planes.svg
        ├── slide_46_stages.svg
        └── slide_63_{local,yarn,k8s,databricks}.png
~~~

Cây trên liệt kê đầy đủ các nhóm nội dung hiện có nhưng rút gọn những phần lặp
lại hoặc do công cụ tự sinh: 305 folder raw `dt=...`, các attempt log Airflow,
nội dung `.git/`, `.pytest_cache/`, `__pycache__/` và staging internals. Những
phần này không chứa source nghiệp vụ độc lập cần đọc từng file.

`logs/` mặc định bị `.gitignore` loại khỏi thay đổi mới. Chỉ snapshot nghiệm
thu đã được chọn lọc và force-add trong commit evidence mới được Git quản lý.

### 2.1 Các file cấu hình ở root

| File | Chức năng |
| --- | --- |
| **docker-compose.yml** | Nguồn sự thật về services, images, network, health checks, mounts, ports và persistent volumes. |
| **.env.example** | Danh sách biến cần có: PostgreSQL, Airflow admin, Fernet key, webserver secret, UID và ports. Thành viên copy thành .env rồi thay placeholder. |
| **.env** | Giá trị thật của máy đang chạy. Không được commit hoặc ghi nội dung secret vào log/tài liệu. |
| **.gitignore** | Chỉ cho phép data/data.csv được track; loại raw/output, logs, .env, caches và artifacts Spark. |
| **.gitattributes** | Chuẩn hóa source text về LF và đánh dấu CSV/binary formats đúng cách. |
| **README.md** | Tóm tắt kiến trúc, data flow, thành phần và quick start. |
| **airflow_subject.docx** | Đề bài local dùng làm đầu vào phân tích, không tham gia runtime. |

### 2.2 Dữ liệu host và dữ liệu runtime

**data/data.csv** là source UCI khoảng 45,6 MB. Script splitter tạo
**data/raw/** trên host. Thư mục này là seed, không phải nơi Spark runtime ghi
output chính.

Khi Compose chạy, service **data-bootstrap** sao chép data.csv và raw/ từ host
vào Docker named volume **pipeline_data**, mount tại
**/opt/project/data** trong Airflow và Spark.

Runtime tree trong volume có dạng:

~~~text
/opt/project/data/
├── data.csv
├── raw/dt=YYYY-MM-DD/transactions.csv
├── curated/year=YYYY/month=MM/day=DD/*.parquet
├── analytics/rfm_daily/dt=YYYY-MM-DD/*.parquet
└── audit/
    ├── rejected/dt=YYYY-MM-DD/*.parquet
    ├── anomalies/dt=YYYY-MM-DD/*.parquet
    └── dq_metrics/dt=YYYY-MM-DD/
        ├── clean.json
        ├── rfm.json
        └── anomalies.json
~~~

Host **data/curated/.spark-staging-*** hiện có là staging artifact từ lần thử
cũ dùng host filesystem. Nó không phải curated output của stack hiện tại và
không được Git track.

## 3. Kiến trúc Docker

### 3.1 Image Airflow

**docker/airflow/Dockerfile:3-21** thực hiện:

1. Base image apache/airflow:2.10.5-python3.11.
2. Chuyển sang root để cài OpenJDK 17 JRE.
3. Quay lại user airflow.
4. Copy requirements.txt.
5. Giữ Airflow 2.10.5 và cài:
   - apache-airflow-providers-apache-spark 5.2.1;
   - pyspark 3.5.5;
   - pytest 8.3.5.

Image kết quả là **ecommerce-airflow:2.10.5-spark3.5.5**. Java/PySpark trong
image cho phép SparkSubmitOperator chạy spark-submit ở client deploy mode.

### 3.2 Services trong Compose

| Service | Dòng | Vai trò |
| --- | ---: | --- |
| postgres | 43-64 | PostgreSQL 16.6, lưu Airflow metadata trong postgres_data. |
| airflow-init | 66-82 | One-shot init; chờ PostgreSQL healthy rồi chạy init-airflow.sh. |
| airflow-webserver | 84-100 | Airflow UI tại host port mặc định 8080. |
| airflow-scheduler | 102-116 | Parse DAG, schedule task và chạy LocalExecutor. |
| spark-master | 118-147 | Spark Standalone master tại spark://spark-master:7077, UI host 8081. |
| spark-worker-1 | 149-168 | Một worker, 1 core, 1 GB RAM. |
| spark-worker-2 | 170-189 | Worker thứ hai, cho phép hai analytics jobs chạy song song. |
| data-bootstrap | 191-202 | One-shot copy host data.csv/raw vào pipeline_data và sửa quyền. |

Airflow dùng LocalExecutor với parallelism 4
(**docker-compose.yml:12-20**). PostgreSQL và pipeline data dùng named volume;
dags, scripts, tests và logs dùng bind mount. Tất cả services ở network
**etl-network**.

Spark daemons chạy user root và umask 000 để worker executors có quyền commit
file trên volume dùng chung. Airflow vẫn chạy bằng user airflow UID 50000.

### 3.3 Airflow initialization

Compose chờ PostgreSQL healthy rồi chạy
**docker/airflow/init-airflow.sh**:

1. **dòng 6-10**: fail fast nếu thiếu admin/Spark environment variables.
2. **dòng 12**: airflow db migrate tạo/nâng metadata schema.
3. **dòng 14-24**: tạo admin nếu chưa tồn tại.
4. **dòng 26-34**: tạo connection **spark_default** nếu chưa có:
   master spark://spark-master:7077, deploy-mode client, binary spark-submit.
5. **dòng 36-42**: tạo **fs_default** để FileSensor dùng absolute path.

Script có tính idempotent: restart stack không tạo trùng user/connection.

## 4. Thứ tự khởi chạy từ đầu đến cuối

### 4.1 Giai đoạn A — Chuẩn bị raw trên Windows host

Đây là bước chuẩn bị ngoài DAG:

~~~powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
~~~

Python bắt đầu ở **split_raw_by_day.py:307-308**, gọi **main()** tại
dòng 282. Call chain:

~~~text
main
  -> build_arg_parser
  -> split_by_day
       -> _read_header -> _check_header
       -> parse_invoice_day cho từng row
       -> _StagingWriter.write
       -> os.replace staging file vào dt=.../transactions.csv
       -> ghi _manifest.json cuối cùng
~~~

**split_by_day:151-253** giữ raw nguyên bản, chỉ dùng InvoiceDate để định tuyến
partition. Nó đọc ISO-8859-1, ghi UTF-8/LF, chuyển bad-date rows vào
_rejected, dùng staging + os.replace để file xuất hiện nguyên tử và hỗ trợ
rerun idempotent.

Hiện workspace có 305 daily raw partitions. Ngày không giao dịch không có
folder, ví dụ 2011-12-03 trong cửa sổ thí nghiệm gần nhất.

### 4.2 Giai đoạn B — Dựng hạ tầng

Lệnh bắt đầu:

~~~powershell
docker compose up -d --build
~~~

Thứ tự logic:

~~~text
Build custom Airflow image
      |
      +--> postgres starts -> becomes healthy
      |       |
      |       +--> airflow-init migrates DB, creates admin/connections
      |               |
      |               +--> webserver starts
      |               +--> scheduler starts and parses dags/
      |
      +--> spark-master starts -> healthy
      |       |
      |       +--> spark-worker-1 registers
      |       +--> spark-worker-2 registers
      |
      +--> data-bootstrap copies host seed into pipeline_data
~~~

Scheduler import file **dags/ecommerce_etl_dag.py**. Các statement trong
block **with DAG** tại dòng 236-338 chạy khi parse để tạo object DAG, task
objects và dependency graph; chúng chưa xử lý dữ liệu ở thời điểm import.

### 4.3 Giai đoạn C — Tạo DagRun

DAG có cấu hình tại **ecommerce_etl_dag.py:225-247**:

- owner data-engineering;
- retries 2, delay 5 phút, exponential backoff, tối đa 30 phút;
- execution timeout mỗi task 2 giờ, SLA 1 giờ;
- schedule daily, start date 2010-12-01 UTC;
- catchup false;
- max_active_runs 1;
- DagRun timeout 2 giờ.

DAG mới bị pause mặc định bởi Compose. Sau khi unpause, run có thể được tạo
bởi scheduler, UI, CLI trigger hoặc airflow dags backfill.

Logical date là nguồn sự thật. Hàm **partition_date:42-50** chuyển logical date
sang ngày UTC. Các SparkSubmitOperator dùng template **{{ ds }}**, vì vậy run
2011-12-08 luôn xử lý partition 2011-12-08, không lấy ngày hệ thống.

## 5. Call chain chi tiết của DAG E2E

Dependency graph được khai báo tại **ecommerce_etl_dag.py:337-338**:

~~~text
start_pipeline
      |
wait_for_raw_file
      |
validate_raw_data
      |
submit_pyspark_etl
      |
  +---+-------------------+
  |                       |
compute_rfm_metrics   detect_anomalies
  |                       |
  +-----------+-----------+
              |
      notify_completion
~~~

### 5.1 start_pipeline

**dòng 248** tạo EmptyOperator. Đây là task đầu tiên nhưng không chạy business
code; nó chỉ đánh dấu entry point và thành công gần như ngay lập tức.

### 5.2 wait_for_raw_file

**dòng 250-257** tạo FileSensor:

- kiểm tra /opt/project/data/raw/dt={{ ds }}/transactions.csv;
- poke mỗi 15 giây;
- timeout 100 giây;
- reschedule mode để không giữ worker slot giữa các lần kiểm tra;
- soft_fail true.

Nếu file xuất hiện, task success và mở đường cho validate. Nếu hết timeout,
task skipped; skip lan xuống các processing tasks. Đây là hành vi đúng cho
ngày không giao dịch.

### 5.3 validate_raw_data

PythonOperator ở **dòng 259-262** gọi hàm
**validate_raw_data:53-102** trong process Airflow:

1. Lấy logical date qua partition_date.
2. Dựng absolute raw path.
3. Kiểm tra file tồn tại và khác rỗng.
4. Đọc header và dòng data đầu tiên bằng csv.reader.
5. So header với tám cột RAW_HEADER.
6. Kiểm tra dòng đầu có đủ tám fields.
7. Trả dict READY/date/path/size.

Return value được Airflow tự lưu vào XCom với key return_value. Empty hoặc bad
schema gây AirflowException để retry; missing file gây AirflowSkipException.

### 5.4 submit_pyspark_etl

SparkSubmitOperator tại **dòng 264-284** dùng:

- connection spark_default;
- application /opt/project/scripts/pyspark_clean.py;
- args --date {{ ds }} --data-root /opt/project/data;
- tối đa 2 Spark cores, executor 1 core/512 MB;
- shuffle partitions 4, adaptive execution và umask 000.

Spark driver chạy trong airflow-scheduler container (client mode). Driver kết
nối Spark Master; Master cấp executors trên hai workers. Driver và executors
cùng nhìn thấy pipeline_data tại /opt/project/data.

#### Call chain của pyspark_clean.py

Entry point là **dòng 710-711**:

~~~text
main:681
  -> parse CLI, resolve_days
  -> build_spark:165
  -> run:610
       -> data_paths
       -> path_exists(raw file)
       -> read_raw:237
       -> clean_transactions:372
            -> parse_columns:282
            -> add_reject_reason:327
       -> compute_metrics:420
       -> gate_failures:473
       -> write_outputs:520
       -> write_metrics:497
  -> spark.stop
~~~

**read_raw:237-257** dùng explicit string schema, header enforcement,
PERMISSIVE mode, corrupt-record column và basePath để lấy partition dt.

**parse_columns:282-324**:

- giữ raw_ columns cho audit;
- trim strings, uppercase invoice/stock codes;
- parse Quantity, InvoiceDate, UnitPrice và CustomerID;
- tạo InvoiceDay và LineTotal.

**add_reject_reason:327-369** áp thứ tự rule:

1. malformed row;
2. invalid invoice date;
3. date/partition mismatch;
4. missing invoice number;
5. missing/invalid customer;
6. cancellation hoặc adjustment invoice;
7. missing stock;
8. invalid/non-positive quantity;
9. invalid/non-positive price;
10. non-product code nếu không bật keep-non-product;
11. exact duplicate.

Mỗi row nhận lý do đầu tiên. Dòng không có reject_reason đi curated; dòng có
lý do đi audit/rejected.

**compute_metrics:420-470** đếm read/clean/rejected, distinct invoices,
customers, revenue và breakdown. **gate_failures:473-494** fail nếu:

- không có raw rows;
- không còn clean row;
- format error rate vượt 1%;
- reject rate vượt 95%.

Nếu gate pass, **write_outputs:520-545** ghi:

- curated Parquet partitionBy year/month/day với dynamic overwrite;
- rejected Parquet partitionBy dt;
- xóa stale partition khi kết quả mới rỗng.

**write_metrics:497-507** ghi clean.json qua file .tmp rồi os.replace. Nếu job
trả exit code khác 0, main raise RuntimeError; spark-submit trả lỗi và Airflow
đánh task failed/retry. RFM/anomaly không được schedule khi cleaning fail.

### 5.5 Hai nhánh analytics song song

Sau cleaning, dependency list ở dòng 338 làm cả hai task ready cùng lúc.
LocalExecutor có đủ slots và mỗi analytics app yêu cầu một core; hai Spark
workers có thể nhận hai applications đồng thời.

#### A. compute_rfm_metrics

Operator tại **ecommerce_etl_dag.py:286-306** submit
**scripts/pyspark_rfm.py** với một core.

Entry point **pyspark_rfm.py:446-447**:

~~~text
main:417
  -> parse CLI, resolve_days
  -> build_spark:105
  -> run:354
       -> xác nhận curated partition của snapshot tồn tại
       -> read_curated:154, đọc toàn bộ history <= snapshot
       -> invalid_rows:178
       -> compute_rfm:215
       -> compute_metrics:247
       -> write_outputs:277
       -> write_metrics:288
  -> spark.stop
~~~

**read_curated:154-171** đọc root curated, kiểm tra stored schema và lọc
InvoiceDay không vượt snapshot.

**compute_rfm:215-244** groupBy CustomerID:

- last_invoice_day = max InvoiceDay;
- Frequency = countDistinct InvoiceNo;
- Monetary = sum LineTotal;
- Recency = snapshot_date - last_invoice_day.

**_score:190-200** dùng cume_dist và score 1-5; ties nhận cùng score. Recency
đảo chiều để khách gần đây có điểm cao. **segment_of:203-212** ánh xạ R/F:
Champions, Loyal, New or Promising, At Risk, Lost, Needs Attention.
High-value yêu cầu f_score >= 4 và m_score >= 4; inactive khi Recency > 90.

**write_outputs:277-285** overwrite trực tiếp
analytics/rfm_daily/dt=ngày và coalesce thành một Parquet part file.
**write_metrics:288-298** atomically ghi rfm.json.

#### B. detect_anomalies

Operator tại **ecommerce_etl_dag.py:308-328** submit
**scripts/pyspark_anomalies.py** với một core.

Entry point **pyspark_anomalies.py:520-521**:

~~~text
main:490
  -> parse CLI, resolve_days
  -> build_spark:108
  -> run:409
       -> xác nhận curated partition
       -> read_curated:157, history <= snapshot
       -> invalid_rows:265
       -> aggregate_orders:182
       -> invalid_orders:276
       -> compute_thresholds:199
       -> flag_anomalies:230
       -> compute_metrics:284
       -> write_outputs:313
       -> write_metrics:326
  -> spark.stop
~~~

**aggregate_orders:182-196** gộp line items theo InvoiceNo, tạo OrderTotal,
LineCount và TotalQuantity; đồng thời kiểm tra một invoice không trải qua nhiều
customer/ngày.

**compute_thresholds:199-227** chỉ dùng invoices có InvoiceDay nhỏ hơn ngày
đang xét:

~~~text
statistical_threshold = history_mean + 3 × history_stddev
~~~

Status là:

- INSUFFICIENT_HISTORY nếu có dưới hai invoice lịch sử;
- ZERO_VARIANCE nếu độ lệch chuẩn <= 0;
- READY nếu tính được ngưỡng.

**flag_anomalies:230-258** đánh dấu invoice hôm nay nếu:

- OrderTotal lớn hơn statistical threshold; hoặc
- OrderTotal lớn hơn fixed threshold 5.000 GBP.

**write_outputs:313-323** chỉ ghi flagged invoices, overwrite partition và vẫn
tạo typed empty Parquet nếu không có anomaly. anomalies.json chứa counts,
history range/mean/stddev, thresholds và anomaly rate.

### 5.6 notify_completion

PythonOperator tại **ecommerce_etl_dag.py:330-335** dùng ALL_DONE và retries 0,
nên trong đường chạy thông thường hoặc khi Spark task lỗi, nó được đánh giá sau
khi cả hai nhánh kết thúc. Ngoại lệ là FileSensor dùng soft_fail: Airflow có thể
đánh dấu trực tiếp toàn bộ downstream là skipped, khiến notify_completion cũng
skipped mà không gọi hàm Python; lần backfill ngày 2011-12-03 đã thể hiện đúng
trường hợp này.

Hàm **notify_completion:116-222**:

1. Lấy state của mọi task upstream từ DagRun.
2. Đọc clean.json, rfm.json và anomalies.json qua _read_metrics.
3. Pull raw validation metadata từ XCom.
4. Log bảng summary và JSON tổng hợp.
5. Push bốn XCom keys: clean_metrics, rfm_metrics, anomalies_metrics,
   pipeline_status.
6. Nếu có failed/upstream_failed, raise AirflowException để DAG fail.
7. Nếu task này vẫn được scheduler gọi và sensor/validation có state skipped,
   raise AirflowSkipException.
8. Nếu không, return summary và success.

Kiểm tra failed upstream ở cuối ngăn tình trạng leaf task success che giấu
failure của Spark jobs.

## 6. Trạng thái và sự kiện chuyển tiếp

| Sự kiện | Kết quả | Sự kiện tiếp theo |
| --- | --- | --- |
| Raw có file hợp lệ | sensor + validation success | submit cleaning |
| Không có raw | sensor soft-skip | downstream skip, no-data day |
| Raw rỗng/sai header | validation failed | retry, không submit Spark |
| Cleaning DQ gate fail | spark-submit non-zero | Airflow retry rồi fail |
| Cleaning success | curated/rejected/metrics được commit | RFM + anomaly ready |
| Một analytics task fail | task kia có thể vẫn hoàn tất | notify chạy rồi fail DAG |
| Cả hai analytics success | metrics/output đủ | notify success |
| Retry/rerun cùng ngày | overwrite đúng partition | không nhân đôi logical data |

## 7. Backfill và lịch sử analytics

Lệnh airflow dags backfill tạo DagRun cho từng logical date. max_active_runs=1
giữ các ngày tuần tự. Mỗi ngày:

1. cleaning thêm curated partition của ngày đó;
2. RFM đọc toàn bộ curated history tới ngày đó;
3. anomaly dùng các invoice trước ngày đó làm baseline.

Thí nghiệm 2026-10-17:

- backfill 2011-12-01 đến 2011-12-07;
- 01, 02, 04, 05, 06, 07 chạy đủ;
- 03 không có raw nên toàn bộ processing branch skip;
- không có failed/deadlocked task;
- analytics của 08 được clear và chạy lại mà không chạy lại cleaning.

Kết quả RFM 08/12 thay đổi từ 105 thành 590 customers; segments trở thành
Champions 291, Loyal 94, At Risk 205. Anomaly có 622 historical invoices,
threshold READY, statistical threshold khoảng 2.849,42 GBP và hai anomalies.

## 8. Idempotency và persistence

| Thành phần | Cơ chế |
| --- | --- |
| Raw splitter | staging + os.replace; manifest ghi cuối. |
| Cleaning | dynamic partition overwrite theo year/month/day. |
| Rejected | overwrite partition dt; xóa stale partition nếu rỗng. |
| RFM | overwrite trực tiếp dt=snapshot. |
| Anomaly | overwrite trực tiếp dt=snapshot, kể cả empty output. |
| Metrics JSON | ghi .tmp rồi os.replace. |
| Airflow metadata | postgres_data named volume. |
| Pipeline data | pipeline_data named volume. |
| Airflow logs | bind mount ./logs. |

Tên physical part file có UUID và có thể thay đổi khi rerun. Idempotency được
đánh giá bằng partition, row count và nội dung, không phải tên file.

## 9. Logging và quan sát

- Airflow UI Grid/Graph: state, duration, retry và dependency.
- Task logs trong **logs/**: stdout/stderr từ operator và spark-submit driver.
- Spark Master UI: workers, applications, executors và cores.
- PostgreSQL: DagRun, TaskInstance, XCom, connection và user metadata.
- clean.json/rfm.json/anomalies.json: audit metrics bền vững theo ngày.
- notify_completion logs: summary hợp nhất của một DagRun.

Các file .crc là Hadoop checksum. _SUCCESS là Spark commit marker. Chúng không
phải business records.

## 10. Tests

**test_split_raw_by_day.py** kiểm tra parsing ngày, partitioning, raw unchanged,
LF encoding, rejects, range, atomic/idempotent rerun, bad header/input và CLI.

**test_pyspark_clean.py** kiểm tra typing, normalization, mọi reject reason,
rule priority, duplicates, schemas, metrics, DQ gates, partition overwrite,
missing input, bad header và CLI.

**test_pyspark_rfm.py** kiểm tra R/F/M, future exclusion, scores/ties, segment,
inactive threshold, invalid curated, history/range, idempotency và CLI.

**test_pyspark_anomalies.py** kiểm tra invoice aggregation, prior-only history,
fallback statuses, fixed/statistical flags, invalid data, empty output,
idempotency và CLI.

**test_dag_structure.py** import DAG và kiểm tra task IDs, dependency graph,
Spark connection, logical-date args, daily schedule và serialized backfill.

Kết quả gần nhất trong Linux Airflow container: **111 passed**, hai warning
OpenLineage deprecation không chặn execution.

## 11. Tài liệu và nội dung phụ trợ

- **docs/SETUP.md**: quy trình dựng stack, trigger, test task, backfill,
  kiểm tra output và tái lập thí nghiệm history-aware.
- **docs/REPORT.md**: quyết định thiết kế, reliability, metrics và bằng chứng
  E2E/backfill đã ghi nhận.
- **docs/evidence/** và **logs/runtime-validation/**: screenshot, task states,
  metrics, schema/output verification và logs cho run chuẩn 2011-12-09.
- **docs/RUNBOOK.md**: daily operations, triage, rerun, backup/restore,
  retention và upgrade.
- **docs/profiling/data_profiling.ipynb**: phân tích dataset làm cơ sở cho
  schema, cleaning, RFM và anomaly rules.
- **latex/main.tex**: report tổng hợp lý thuyết, implementation, data contract,
  reliability và bằng chứng E2E; **latex/README.md** mô tả cách build PDF.
- **slide_bigdata/**: project thuyết trình độc lập; không được mount vào
  Compose và không nằm trong DAG ecommerce_daily_etl.

## 12. Điểm vào quan trọng để đọc code

Để hiểu nhanh project, đọc theo thứ tự:

1. **docker-compose.yml:1-210** — topology và storage.
2. **docker/airflow/init-airflow.sh:1-44** — bootstrap Airflow.
3. **dags/ecommerce_etl_dag.py:225-338** — DAG/task/dependencies.
4. **dags/ecommerce_etl_dag.py:42-222** — validation và completion logic.
5. **scripts/pyspark_clean.py:610-711** rồi các transform 282-545.
6. **scripts/pyspark_rfm.py:354-447** rồi scoring 190-298.
7. **scripts/pyspark_anomalies.py:409-521** rồi thresholds 182-336.
8. **tests/** để xem executable specifications.
9. **docs/SETUP.md**, **REPORT.md**, **RUNBOOK.md** cho setup và vận hành.
10. **latex/main.tex** cho report học thuật tổng hợp của toàn bộ project.

## 13. Ranh giới trách nhiệm

Airflow quyết định **khi nào**, **thứ tự nào**, retry/timeout/state/log/XCom.
Spark quyết định **xử lý dữ liệu như thế nào**. PostgreSQL giữ orchestration
metadata. pipeline_data giữ runtime datasets. Git giữ source/config/docs và
source CSV, không giữ secrets hoặc generated data.
