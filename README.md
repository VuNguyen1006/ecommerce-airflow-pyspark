# E-commerce ETL: Apache Airflow + PySpark

Pipeline ETL hằng ngày cho bộ dữ liệu **UCI Online Retail**. Apache Airflow điều phối thời điểm và thứ tự chạy; Apache Spark/PySpark thực hiện biến đổi dữ liệu. Toàn bộ môi trường Linux (Airflow, PostgreSQL và Spark) chạy bằng Docker Desktop trên Windows.

> Trạng thái: hạ tầng Docker, DAG và bộ kiểm thử end-to-end đang được triển khai. Các lệnh trong tài liệu mô tả cấu hình mục tiêu; chỉ coi là đã nghiệm thu sau khi có kết quả E2E được ghi trong `docs/REPORT.md`.

## Kiến trúc mục tiêu

```text
Docker Compose
  ├── postgres                 Airflow metadata (persistent volume)
  ├── airflow-webserver        Airflow UI
  ├── airflow-scheduler        scheduler / LocalExecutor
  ├── spark-master             spark://spark-master:7077
  └── spark-worker             Spark executors

Persistent named volumes
  pipeline_data -> /opt/project/data  (Airflow + Spark shared runtime data)
  postgres_data -> PostgreSQL metadata

Source-code bind mounts
  ./scripts -> /opt/project/scripts
  ./dags    -> /opt/airflow/dags
```

## Luồng dữ liệu

```text
Host seed: data/data.csv + data/raw/
  -> data-bootstrap copies them into pipeline_data
  -> /opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv
  -> curated/year=YYYY/month=MM/day=DD/       (Parquet)
  -> analytics/rfm_daily/dt=YYYY-MM-DD/       (Parquet)
  -> audit/anomalies/dt=YYYY-MM-DD/           (Parquet)
```

Các metrics JSON được ghi tại `/opt/project/data/audit/dq_metrics/dt=YYYY-MM-DD/` trong named volume `pipeline_data`. Thư mục host `data/` chỉ là source/seed; dữ liệu runtime dẫn xuất không được commit vào Git.

## Thành phần mã nguồn

| Đường dẫn | Mục đích |
| --- | --- |
| `scripts/split_raw_by_day.py` | Chia CSV nguồn thành daily raw partitions. |
| `scripts/pyspark_clean.py` | Làm sạch raw data, ghi curated/rejected/metrics. |
| `scripts/pyspark_rfm.py` | Tính daily RFM, segment và inactive customers. |
| `scripts/pyspark_anomalies.py` | Phát hiện invoice bất thường từ curated data. |
| `dags/ecommerce_etl_dag.py` | DAG Airflow `ecommerce_daily_etl`. |
| `tests/` | Unit/integration tests cho jobs và DAG. |

## Bắt đầu nhanh

1. Cài Docker Desktop (WSL 2 backend), Git và VS Code trên Windows.
2. Tạo `.env` từ `.env.example`, đặt password local riêng và không commit file `.env`.
3. Chuẩn bị source seed `data/raw/` bằng `python scripts/split_raw_by_day.py`.
4. Dựng stack bằng `docker compose up -d --build`; service `data-bootstrap` sao chép source seed vào named volume `pipeline_data`.
5. Truy cập Airflow UI theo URL/credential nêu trong `.env.example`, sau đó kiểm tra DAG `ecommerce_daily_etl`.

Hướng dẫn từng bước và xử lý lỗi: [SETUP.md](docs/SETUP.md). Vận hành, backup và backfill: [RUNBOOK.md](docs/RUNBOOK.md). Thiết kế nghiệp vụ và tiêu chí nghiệm thu: [REPORT.md](docs/REPORT.md).

## Nguyên tắc vận hành

- Mọi Spark job nhận `--date YYYY-MM-DD --data-root /opt/project/data` khi chạy trong container.
- Logical date của Airflow quyết định partition; không sử dụng ngày hệ thống trong transformation.
- Rerun cùng ngày phải overwrite đúng partition, không nhân đôi dữ liệu.
- Airflow chỉ orchestration; không đưa transformation nặng vào task Python.
- Password/connection không được hard-code vào DAG hay commit vào Git.
