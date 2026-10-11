# Báo cáo thiết kế: E-commerce ETL với Airflow và PySpark

## Mục tiêu

Pipeline xử lý daily partitions của UCI Online Retail theo mô hình tách biệt: Airflow quản lý **khi nào** và **theo thứ tự nào** công việc chạy; PySpark/Spark thực hiện **biến đổi dữ liệu**. Thiết kế hướng đến vận hành local bằng Docker Desktop trên Windows và có thể được bảo trì 6–12 tháng.

## Kiến trúc

| Thành phần | Vai trò |
| --- | --- |
| PostgreSQL | Lưu Airflow metadata, trạng thái task/DAG và lịch sử chạy. |
| Airflow Webserver | Airflow UI, Grid/Graph, logs và trigger/backfill. |
| Airflow Scheduler | Lập lịch, dispatch task, retry và theo dõi trạng thái. |
| Spark Master | Endpoint Spark standalone nhận job. |
| Spark Worker | Cấp executors cho Spark jobs. |

PostgreSQL dùng named volume. Dữ liệu runtime chung dùng named volume `pipeline_data`, mount tại `/opt/project/data` trong Airflow và Spark; service `data-bootstrap` sao chép source seed `data/data.csv` và `data/raw/` từ host vào volume này. `scripts/` được bind mount tại `/opt/project/scripts`. Connection `spark_default` được khởi tạo bằng cấu hình deploy, không đặt secret trong mã DAG.

## Data contract

```text
raw/dt=YYYY-MM-DD/transactions.csv
curated/year=YYYY/month=MM/day=DD/             Parquet
analytics/rfm_daily/dt=YYYY-MM-DD/             Parquet
audit/anomalies/dt=YYYY-MM-DD/                 Parquet
audit/rejected/dt=YYYY-MM-DD/                  Parquet
audit/dq_metrics/dt=YYYY-MM-DD/{clean,rfm,anomalies}.json
```

Mọi Spark job sử dụng `--date YYYY-MM-DD --data-root /opt/project/data`. Logical date/data interval của Airflow là nguồn sự thật cho partition; không lấy ngày hệ thống. Cách này bảo đảm rerun và backfill xác định được output tương ứng.

## Nghiệp vụ DAG

```text
start_pipeline
  -> validate_raw_data
  -> submit_pyspark_etl
  -> [compute_rfm_metrics, detect_anomalies]
  -> notify_completion
```

| Task | Trách nhiệm |
| --- | --- |
| `validate_raw_data` | Kiểm tra raw file theo logical date, kích thước, header và data rows. Missing no-data day phải skip có chủ đích; file rỗng/sai schema phải fail. |
| `submit_pyspark_etl` | Submit `pyspark_clean.py`, ghi curated, rejected và `clean.json`. |
| `compute_rfm_metrics` | Submit `pyspark_rfm.py` trên curated history đến ngày snapshot. |
| `detect_anomalies` | Submit `pyspark_anomalies.py` với history trước ngày snapshot. |
| `notify_completion` | Tổng hợp metrics/log status với trigger rule phù hợp, không truyền data lớn qua XCom. |

Hai analytics task chỉ phụ thuộc cleaning, không phụ thuộc lẫn nhau; do đó chúng phải được scheduler dispatch song song khi executor/parallelism cho phép. `max_active_runs=1` được dùng cho dải backfill để giữ đúng lịch sử anomaly; điều đó không cản trở hai analytics tasks cùng ngày chạy song song.

## Quy tắc xử lý dữ liệu

`split_raw_by_day.py` sao chép CSV nguồn sang landing zone theo ngày mà không cleaning. `pyspark_clean.py` áp explicit schema, phân loại reject, ghi curated Parquet partitioned và áp data-quality gate. RFM định nghĩa snapshot theo ngày:

- Recency: số ngày từ snapshot đến invoice gần nhất.
- Frequency: số invoice khác nhau.
- Monetary: tổng `LineTotal` GBP.

Anomaly tính ở cấp invoice. Một đơn bị cờ nếu tổng đơn vượt ngưỡng thống kê `mean + sigma_multiplier × stddev` của lịch sử *trước* ngày đó, hoặc vượt ngưỡng cố định. Cờ anomaly là kết quả audit, không tự khẳng định fraud hay doanh thu ròng.

## Reliability và idempotency

- Retry có giới hạn, retry delay và execution timeout áp dụng ở Airflow task.
- Spark exit code khác 0 khiến task fail để Airflow retry theo policy.
- Jobs overwrite partition của ngày xử lý; rerun cùng logical date không được tạo duplicate.
- Output chỉ được kiểm tra sau task thành công; raw source không bị DAG sửa.
- Backfill có phạm vi ngày tường minh và được theo dõi trong Airflow UI.
- Ngày không giao dịch là `skipped` theo policy, khác với raw hỏng/rỗng.

## Monitoring và bảo trì

Nguồn quan sát chính là Airflow UI (Grid/Graph, duration, retries, logs) kết hợp metrics JSON theo ngày. Backup PostgreSQL phải nằm ngoài Docker volume và được kiểm tra restore định kỳ. Raw/curated/audit phải có retention và dung lượng được review hàng tháng. Images Airflow/Spark/providers phải pin version; nâng cấp trước ở môi trường thử nghiệm.

Chi tiết thủ tục vận hành nằm ở [RUNBOOK.md](RUNBOOK.md).

## Trạng thái xác nhận

Tài liệu này mô tả thiết kế, không phải bằng chứng E2E. Phần sau sẽ được cập nhật sau khi Docker stack/DAG hoàn thiện:

| Hạng mục | Bằng chứng cần có | Trạng thái hiện tại |
| --- | --- | --- |
| Stack khởi động | `docker compose ps`, logs init | Chưa ghi nhận E2E. |
| Airflow parse DAG | UI/CLI không có import error | Chưa ghi nhận E2E. |
| Airflow submit Spark | logs task + Spark logs | Chưa ghi nhận E2E. |
| Parallel RFM/anomaly | timestamps hoặc Airflow Grid | Chưa ghi nhận E2E. |
| Retry/rerun/backfill | DAG run IDs và output partitions | Chưa ghi nhận E2E. |
| Persistence/restore | kết quả restart và test restore | Chưa ghi nhận E2E. |
