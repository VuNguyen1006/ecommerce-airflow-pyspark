# Kế hoạch end-to-end: Airflow + PySpark cho E-commerce ETL

## 1. Mục tiêu và phạm vi

Thiết lập môi trường Apache Airflow chạy trong Docker Desktop trên Windows để
điều phối pipeline ETL hằng ngày cho bộ dữ liệu UCI Online Retail. Airflow là
orchestration plane: lập lịch, kiểm tra điều kiện đầu vào, submit Spark jobs,
retry, theo dõi trạng thái và thông báo kết quả. PySpark/Spark là compute plane:
đọc, biến đổi và ghi dữ liệu.

Kết quả cuối cùng phải có thể vận hành và bảo trì trong 6--12 tháng, bao gồm:

- Docker Compose dựng được Airflow, PostgreSQL, Spark Master và Spark Worker.
- Airflow UI nhận diện DAG và có thể thực thi pipeline từ đầu đến cuối.
- Ba Spark job cleaning, RFM và anomaly chạy thông qua Airflow.
- Output, logs, metadata và cấu hình có tính bền vững qua lần khởi động lại
  container.
- Có kiểm thử, hướng dẫn cài đặt, runbook backup/restore và chính sách bảo trì.

## 2. Hiện trạng và điểm xuất phát

Repository hiện có:

- `scripts/split_raw_by_day.py`: chia CSV nguồn thành raw landing zone theo
  ngày.
- `scripts/pyspark_clean.py`: làm sạch raw data, ghi curated Parquet, rejected
  rows và data-quality metrics.
- `scripts/pyspark_anomalies.py`: đánh dấu invoice bất thường từ curated
  Parquet.
- `scripts/pyspark_rfm.py`: chỉ có trên nhánh `rfm-metrics`; tính RFM, segment
  và inactive customers.
- `docs/profiling/data_profiling.ipynb`: cơ sở dữ liệu cho các quy tắc cleaning
  và ngưỡng analytics.

`feature/pyspark-clean` là tổ tiên của `main`; `rfm-metrics` kế thừa `main` và
bổ sung RFM. Vì thế việc triển khai Airflow sẽ bắt đầu từ `rfm-metrics` (hoặc
merge/fast-forward nội dung nhánh này vào nhánh phát triển Airflow) để có đủ ba
Spark job trước khi tích hợp.

Các phần chưa có và sẽ được bổ sung là DAG, Docker Compose, image Airflow,
Airflow/Spark connection, tài liệu setup/report, runbook và test anomaly/DAG.

## 3. Kiến trúc mục tiêu

```text
Windows host
  |
  +-- Docker Desktop / Docker Compose
       |
       +-- PostgreSQL
       |     +-- Airflow metadata database (persistent volume)
       |
       +-- Airflow Webserver
       |     +-- Airflow UI
       |
       +-- Airflow Scheduler (LocalExecutor)
       |     +-- submit và giám sát task; cho phép hai task song song
       |
       +-- Spark Master  (spark://spark-master:7077)
       |
       +-- Spark Worker
             +-- Spark executors

Persistent named volume trong các container cần thiết:
  pipeline_data -> /opt/project/data   (Airflow + Spark shared runtime data)

Source-code bind mounts:
  ./scripts -> /opt/project/scripts
  ./dags    -> /opt/airflow/dags       (Airflow containers)

`data/data.csv` và `data/raw/` trên host là source seed. Service `data-bootstrap`
sao chép chúng vào `pipeline_data`; curated, analytics và audit chỉ tồn tại trong
named volume ở trạng thái kiến trúc hiện tại.
```

Airflow image phải có Java, Spark client (`spark-submit`) và Airflow Spark
provider tương thích. `SparkSubmitOperator` chạy từ Airflow container, kết nối
đến `spark://spark-master:7077`; Spark executors trên Worker đọc/ghi cùng đường
dẫn `/opt/project/data`. Không cài Airflow, Spark hay Java trực tiếp vào Windows.

## 4. Hợp đồng dữ liệu và quy ước đường dẫn

```text
/opt/project/data/
  data.csv                                      # nguồn, versioned
  raw/dt=YYYY-MM-DD/transactions.csv            # landing zone
  curated/year=YYYY/month=MM/day=DD/            # Parquet làm sạch
  analytics/rfm_daily/dt=YYYY-MM-DD/            # RFM Parquet
  audit/anomalies/dt=YYYY-MM-DD/                # anomalies Parquet
  audit/rejected/dt=YYYY-MM-DD/                 # quarantined raw rows
  audit/dq_metrics/dt=YYYY-MM-DD/
    clean.json
    rfm.json
    anomalies.json
```

Nguyên tắc:

- Một DAG run sử dụng logical date/data interval, không dùng ngày hệ thống.
- Tất cả jobs nhận `--date YYYY-MM-DD --data-root /opt/project/data`.
- Rerun cùng ngày chỉ overwrite partition của ngày đó; không tạo bản ghi trùng.
- Raw source không bị DAG sửa đổi; `split_raw_by_day.py` là bước chuẩn bị dữ
  liệu độc lập hoặc one-off bootstrap.
- Dataset có những ngày không có giao dịch (ví dụ thứ Bảy). Missing raw file
  trong trường hợp này là `skipped`, không phải failure.

## 5. DAG nghiệp vụ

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

### 5.1 Cấu hình DAG

- File: `dags/ecommerce_etl_dag.py`.
- Lịch: daily; partition date lấy từ logical date (`{{ ds }}`), không lấy
  interval start của manual trigger.
- `catchup=False` trong vận hành thường ngày; backfill được gọi có chủ đích qua
  Airflow CLI/UI với khoảng ngày rõ ràng.
- `max_active_runs=1` để các ngày backfill được xử lý tuần tự; điều này tránh
  anomaly của ngày sau đọc thiếu curated history của ngày trước.
- LocalExecutor có `parallelism >= 2`, để RFM và anomaly cùng chạy sau cleaning.
- Mỗi task có retries hữu hạn, retry delay, execution timeout và log rõ ràng.

### 5.2 Hành vi task

| Task | Loại dự kiến | Trách nhiệm |
| --- | --- | --- |
| `start_pipeline` | `EmptyOperator` | Đánh dấu bắt đầu DAG run. |
| `validate_raw_data` | `PythonOperator` | Kiểm tra daily raw file tồn tại, lớn hơn 0, header đúng schema và có data row. File thiếu ở ngày không giao dịch raise `AirflowSkipException`; file rỗng hoặc schema sai fail để retry. |
| `submit_pyspark_etl` | `SparkSubmitOperator` | Chạy `pyspark_clean.py` cho logical date; kiểm tra exit code và metrics. |
| `compute_rfm_metrics` | `SparkSubmitOperator` | Chạy `pyspark_rfm.py` sau cleaning. |
| `detect_anomalies` | `SparkSubmitOperator` | Chạy `pyspark_anomalies.py` sau cleaning. |
| `notify_completion` | `PythonOperator` | Dùng `trigger_rule=all_done`; đọc các JSON metrics, tổng hợp logs cho success/failure/skip và thực hiện notification nếu được cấu hình. |

Không đưa logic xử lý dữ liệu nặng vào PythonOperator. DAG chỉ kiểm tra,
điều phối và submit; transformation chạy trên Spark.

## 6. Kế hoạch triển khai theo giai đoạn

### Giai đoạn 0 -- Tạo nhánh và baseline

1. Tạo nhánh phát triển Airflow từ `rfm-metrics`.
2. Xác nhận ba Spark jobs có giao diện CLI thống nhất.
3. Bổ sung `tests/test_pyspark_anomalies.py`, vì anomaly hiện chưa có test.
4. Chạy Spark unit/integration tests trong Linux container thay vì phụ thuộc
   Python/PySpark cài trên Windows host.

**Hoàn thành khi:** ba Spark jobs chạy độc lập trên `/opt/project/data`, có
exit code và output metrics xác định được.

### Giai đoạn 1 -- Chuẩn bị raw landing zone và smoke test Spark

1. Chạy `split_raw_by_day.py` để sinh `data/raw/dt=...` từ `data/data.csv`.
2. Chạy smoke test cleaning cho một ngày có dữ liệu.
3. Chuẩn bị một cửa sổ lịch sử (ví dụ 2011-12-01 đến 2011-12-09) để cleaning,
   RFM và anomaly đều có dữ liệu đầu vào và anomaly có history.
4. Xác nhận partition Parquet, rejected data và ba metrics JSON.

**Hoàn thành khi:** Spark-only flow tạo được curated, RFM và anomaly outputs
đúng contract.

### Giai đoạn 2 -- Docker Compose và persistent storage

Thêm các tài nguyên:

```text
docker-compose.yml
.env.example
docker/airflow/Dockerfile
docker/airflow/requirements.txt
docker/airflow/init-connections.sh (nếu cần)
```

Compose gồm:

- `postgres`: metadata DB của Airflow, named volume riêng.
- `airflow-init`: migrate DB, tạo admin account, tạo/kiểm tra connection;
  chạy một lần rồi kết thúc.
- `airflow-webserver`: UI.
- `airflow-scheduler`: orchestration bằng LocalExecutor.
- `spark-master`: Spark standalone master.
- `spark-worker`: Spark worker kết nối tới master.

Storage bền vững:

- Named volume cho PostgreSQL.
- Named volume cho Airflow logs nếu không dùng bind mount logs.
- Named volume `pipeline_data` mount tại `/opt/project/data` trong Airflow và
  Spark Worker; `data-bootstrap` seed `data/data.csv` và `data/raw/` từ host.
- Bind mount `./scripts` theo cùng path trong Airflow và Spark Worker.
- Dags mount read-only nếu không cần Airflow ghi vào source.

**Hoàn thành khi:** `docker compose up -d` khởi động ổn định; restart stack
không làm mất metadata Airflow hoặc output data.

### Giai đoạn 3 -- Secrets, connection và security baseline

1. Commit `.env.example` với biến tên, không có secret thực.
2. Đặt `.env` local vào `.gitignore`; nó chứa PostgreSQL password và Airflow
   admin password do người vận hành tự cung cấp.
3. Truyền Airflow metadata database URL qua environment variables.
4. Tạo `spark_default` bằng init script hoặc Airflow configuration; cấu hình
   host Spark Master, port, deploy mode và binary cần thiết.
5. Không đưa password, connection string có password hoặc token vào DAG.

**Hoàn thành khi:** Airflow kết nối PostgreSQL và Spark, trong khi source Git
không chứa secret.

### Giai đoạn 4 -- Tích hợp DAG

1. Viết DAG và các helper validate/summary nhỏ, thuần Python.
2. Dùng template logical date trong application arguments của ba
   `SparkSubmitOperator`.
3. Đặt dependency để RFM và anomaly cùng downstream từ cleaning, không nối
   tuần tự với nhau.
4. `notify_completion` đọc `audit/dq_metrics/dt=...` thay vì phụ thuộc vào
   stdout/XCom lớn; chỉ metadata validate nhỏ mới dùng XCom nếu cần.
5. Đặt retry, timeout, owner, tags, documentation string và alert policy.
6. Thêm `tests/test_dag_structure.py` để import DAG, kiểm tra task IDs,
   dependency graph, schedule và các task Spark.

**Hoàn thành khi:** DAG hiển thị đúng graph trong UI, không có import error,
và hai analytics task thực sự được scheduler dispatch song song.

### Giai đoạn 5 -- Kiểm thử end-to-end

| Kịch bản | Kết quả mong đợi |
| --- | --- |
| Happy path, ngày có dữ liệu | Curated, RFM, anomalies và metrics được tạo; DAG thành công. |
| Kiểm tra song song | Task instances RFM và anomaly overlap trong UI/log timestamps. |
| Raw file thiếu ở ngày nghỉ | Validation và downstream được skip có chủ đích; summary ghi `no data`. |
| Raw file rỗng/sai header | Validation fail, retry theo cấu hình; không chạy Spark. |
| Spark job fail có chủ đích | Airflow retry đúng số lần rồi fail, logs đủ chẩn đoán. |
| Rerun cùng logical date | Partition ngày đó bị thay thế, không duplicate dữ liệu. |
| Backfill dải ngày | Các ngày xử lý theo thứ tự, ngày không có data được skip; outputs đúng partition. |
| Restart stack | Metadata Airflow, logs cần thiết và data outputs vẫn tồn tại. |

Kiểm thử end-to-end sẽ dùng một cửa sổ dữ liệu lịch sử nhỏ trước; sau đó mới
chạy backfill rộng hơn. Kết quả bao gồm screenshot DAG Grid/Graph và log mẫu.

### Giai đoạn 6 -- Monitoring, backup và maintenance

Monitoring:

- Airflow UI (Grid, Graph, task logs, duration, retries) là giao diện vận hành
  chính.
- `notify_completion` ghi summary metrics theo ngày.
- Các Spark jobs giữ metrics JSON và exit code rõ ràng.
- Thống nhất timezone (UTC trong Spark; timezone DAG được ghi rõ trong docs).

Backup và retention:

- PostgreSQL: `pg_dump` theo lịch, lưu bản backup ngoài Docker volume; kiểm tra
  restore định kỳ.
- Data: snapshot/backup named volume `pipeline_data` theo chính sách lưu trữ của
  nhóm; raw và curated phải có retention xác định. Không coi thư mục host
  `data/` là bản sao đầy đủ của runtime outputs.
- Airflow metadata/logs: chạy `airflow db clean` theo lịch đã được chấp thuận,
  sau khi backup; quy định số ngày giữ lại.
- Docker images: pin version/digest; nâng version ở môi trường thử nghiệm trước
  production-like local stack.
- Hàng tháng: kiểm tra dung lượng volume/log, failed DAG runs, retry rate,
  backup validity và security updates.

**Hoàn thành khi:** có quy trình vận hành có thể thực hiện lặp lại mà không cần
biết nội bộ source code.

### Giai đoạn 7 -- Documentation và handoff

Tạo:

- `docs/SETUP.md`: prerequisite Windows/Docker Desktop, cấu hình `.env`, build,
  up/down, truy cập UI, tạo raw data, chạy DAG, troubleshooting.
- `docs/REPORT.md`: DAG/Operators/Sensors/XCom/Connections/Hooks/Backfill,
  idempotency, orchestration plane vs compute plane, schema, cleaning và công
  thức RFM/anomaly.
- `docs/RUNBOOK.md`: daily operations, failure triage, rerun, backfill,
  PostgreSQL restore, backup, retention và upgrade procedure.
- README: cập nhật quick start, kiến trúc ngắn, link tới tài liệu.

## 7. Tiêu chí nghiệm thu cuối cùng

Nhiệm vụ được coi là hoàn thành khi tất cả điều kiện sau đúng:

1. Docker Compose khởi động được PostgreSQL, Airflow Webserver/Scheduler và
   Spark Master/Worker.
2. Airflow UI truy cập được, DAG được parse không lỗi và dùng PostgreSQL
   persistent metadata database.
3. `spark_default` hoạt động; Airflow submit được Spark job tới Spark Master.
4. Airflow và Spark truy cập được đúng shared paths cho raw, curated, analytics
   và audit data.
5. DAG hoàn thành end-to-end; RFM và anomaly chạy song song thật.
6. Retry, failure handling, rerun idempotent, skip no-data day và backfill đã
   được kiểm thử.
7. Output có đúng Parquet/partition contract; metrics và logs chứng minh kết
   quả.
8. Không có secret hard-coded trong DAG hoặc Git.
9. `SETUP.md`, `REPORT.md` và `RUNBOOK.md` đủ để thành viên khác dựng lại và
   vận hành stack.

## 8. Thứ tự thực hiện

1. Base từ `rfm-metrics`; hoàn thiện và test ba Spark jobs.
2. Chuẩn bị raw data và chạy Spark-only smoke tests.
3. Dựng Docker Compose và xác nhận shared storage.
4. Khởi tạo Airflow/PostgreSQL và Spark connection.
5. Viết DAG và test cấu trúc DAG.
6. Chạy E2E, kiểm tra song song/retry/rerun/backfill.
7. Hoàn thiện monitoring, backup policy và tài liệu.
8. Review, merge về `main` và tạo release tag.
