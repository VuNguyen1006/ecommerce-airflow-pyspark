# Cài đặt môi trường Airflow + Spark

Tài liệu này hướng dẫn dựng môi trường phát triển trên Windows bằng Docker Desktop. Không cần cài Airflow, Spark hoặc Java trực tiếp lên Windows.

> Đây là hướng dẫn cho cấu hình mục tiêu. Sau kiểm thử E2E, cần cập nhật mục **Xác nhận E2E** bằng phiên bản image, URL và kết quả chạy thực tế.

## Điều kiện trước

- Windows 10/11 64-bit, Docker Desktop chạy với WSL 2 backend; Git và VS Code.
- Khuyến nghị 4 CPU, 8 GB RAM khả dụng cho Docker và vài GB đĩa trống.
- Repository có `data/data.csv` (UCI Online Retail). Nếu clone không kèm file này, hãy lấy đúng dataset đã được nhóm phê duyệt.

```powershell
docker version
docker compose version
git status
```

## Cấu hình secrets

Tại root repository, tạo file local:

```powershell
Copy-Item .env.example .env
git check-ignore .env
```

Thay mọi giá trị mẫu trong `.env` bằng password đủ mạnh. `.env` không được commit, gửi qua chat, hay chép vào DAG. `.env.example` là nguồn chuẩn về tên biến credential PostgreSQL/Airflow và port UI.

## Chuẩn bị daily raw partitions

Airflow đọc raw partition theo logical date từ named volume `pipeline_data`:

```text
/opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv
```

Trên host, tạo source seed từ CSV nguồn một lần:

```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw
```

Hoặc tạo một cửa sổ test nhỏ:

```powershell
python scripts/split_raw_by_day.py --input data/data.csv --output data/raw `
  --start-date 2011-12-01 --end-date 2011-12-09
```

Script chỉ copy raw data và ghi manifest; không cleaning. Khi Compose khởi động,
`data-bootstrap` sao chép `data/data.csv` và `data/raw/` từ host vào named volume
`pipeline_data`, nơi Airflow và Spark thực sự đọc/ghi. Ngày không giao dịch không
có folder `dt=...`; DAG cần skip theo policy, thay vì tạo file rỗng.

## Khởi động stack

```powershell
docker compose config
docker compose up -d --build
docker compose ps
docker compose logs -f airflow-init
```

Các services mục tiêu: `postgres`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`, `data-bootstrap`. `airflow-init` và `data-bootstrap` là job một lần; trạng thái hoàn tất của chúng không cần duy trì `Up`.

Airflow UI mặc định là `http://localhost:8080`; port và tài khoản thực tế lấy từ `.env.example`/`.env`. Khi khởi động không thành công, xem log scheduler và Spark:

```powershell
docker compose logs --tail 300 airflow-scheduler
docker compose logs --tail 300 spark-master
docker compose logs --tail 300 spark-worker
```

## Kiểm tra kết nối và shared storage

Sau bootstrap, xác minh `spark_default` và named volume dùng chung:

```powershell
docker compose exec airflow-scheduler airflow connections get spark_default
docker compose exec spark-worker sh -lc "ls -la /opt/project/data"
docker compose exec airflow-scheduler sh -lc "ls -la /opt/project/scripts"
```

`spark_default` phải trỏ đến `spark://spark-master:7077`. Airflow driver và Spark worker phải cùng thấy `/opt/project/data` từ volume `pipeline_data`; không truyền đường dẫn host như `D:\...` vào Spark job.

## Chạy DAG

Khi DAG `ecommerce_daily_etl` xuất hiện trong UI:

1. Kiểm tra không có import error.
2. Trigger một logical date trùng raw partition có dữ liệu.
3. Theo dõi `validate_raw_data` rồi `submit_pyspark_etl`.
4. Sau cleaning, xác nhận `compute_rfm_metrics` và `detect_anomalies` overlap thời gian trong Grid/Graph view.
5. Kiểm tra output/metrics theo đúng logical date:

```powershell
docker compose exec spark-worker sh -lc "find /opt/project/data/curated -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker sh -lc "find /opt/project/data/analytics/rfm_daily -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker sh -lc "find /opt/project/data/audit/anomalies -maxdepth 4 -type f 2>/dev/null"
docker compose exec spark-worker sh -lc "find /opt/project/data/audit/dq_metrics -maxdepth 4 -type f 2>/dev/null"
```

## Quản trị thường dùng

```powershell
# Dừng services, giữ named volumes (PostgreSQL và pipeline_data)
docker compose down

# Khởi động lại stack
docker compose up -d

# Xem trạng thái services
docker compose ps
```

Không dùng `docker compose down -v` để xử lý lỗi thông thường: lệnh đó xóa PostgreSQL metadata volume. Cần backup/approval trước nếu chủ đích reset.

## Troubleshooting

| Hiện tượng | Kiểm tra trước | Hướng xử lý |
| --- | --- | --- |
| UI không mở được | `docker compose ps`, log init/webserver | Chờ init hoặc kiểm tra port/config `.env`. |
| DAG không xuất hiện | Airflow import errors, mount `dags/` | Sửa import/dependency, không copy tay file vào container. |
| Spark không submit | `spark_default`, logs master/worker | Kiểm tra URL master, DNS service và Spark client image. |
| Executor không thấy input | `ls /opt/project/data` ở Airflow/worker | Kiểm tra `pipeline_data`, `data-bootstrap` và dùng cùng đường dẫn container. |
| Validation fail | file raw, header, kích thước | Khôi phục/tạo đúng raw partition, không bypass validation. |

## Xác nhận E2E cần bổ sung

Chưa ghi nhận E2E trong tài liệu này. Khi nghiệm thu, ghi lại phiên bản Airflow/provider/Spark, UI URL (không password), logical date/DAG run ID happy path, bằng chứng parallelism, retry, rerun idempotent và backfill.
