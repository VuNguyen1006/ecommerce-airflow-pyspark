# Runbook vận hành Airflow + Spark

Tài liệu dành cho người vận hành local stack. Chỉ thực hiện thao tác có thể ghi/xóa dữ liệu sau khi đã xác định đúng environment, logical date và có backup phù hợp.

## Daily checklist

1. Kiểm tra `docker compose ps`: PostgreSQL, webserver, scheduler, Spark Master/Worker phải ở trạng thái mong đợi; `airflow-init` chỉ là job một lần.
2. Trong Airflow UI, xem failed/running DAG runs, retries và duration bất thường.
3. Kiểm tra raw partition trong named volume tại `/opt/project/data/raw/dt=YYYY-MM-DD/transactions.csv` (qua `docker compose exec spark-worker ...`).
4. Sau run thành công, đối chiếu curated, RFM, anomaly và ba metrics JSON đúng logical date.
5. Theo dõi dung lượng Docker, PostgreSQL volume, `pipeline_data` và logs.

## Phân loại sự cố

| Sự cố | Dấu hiệu | Hành động đầu tiên |
| --- | --- | --- |
| Không có raw ngày đó | Validation skip | Xác nhận đó là ngày không giao dịch; không tự tạo file rỗng. |
| Raw file hỏng/rỗng | Validation failed/retry | Kiểm tra producer, kích thước/header; khôi phục raw partition rồi rerun. |
| Cleaning DQ gate | Spark exit code 2 | Đọc `clean.json` và Spark log; sửa source/rule qua review, không bypass tùy tiện. |
| RFM/anomaly fail | Spark task failed | Kiểm tra curated partition/schema và log master/worker. |
| Không parallel | RFM/anomaly nối đuôi | Kiểm tra scheduler executor/parallelism và resource Spark. |
| UI/scheduler không ổn định | Service restart/unhealthy | Lấy logs trước; không xóa volumes để thử lại. |

```powershell
docker compose logs --tail 300 airflow-scheduler
docker compose logs --tail 300 spark-master
docker compose logs --tail 300 spark-worker
```

## Retry và rerun

Retry tự động chỉ dành cho lỗi tạm thời theo cấu hình DAG. Trước khi bấm **Clear** hoặc trigger lại task, xác định nguyên nhân trong task log. Khi input/output đã được sửa, rerun đúng logical date. Jobs overwrite partition ngày đó, nhưng vẫn phải kiểm tra metrics và row counts sau rerun.

Không xóa manual một partition đang được task khác sử dụng. Nếu buộc phải dọn output hỏng, dừng/clear run liên quan, xác định chính xác partition, backup hoặc chuyển nó sang quarantine trước rồi mới rerun.

## Backfill

1. Xác nhận đủ raw partitions trong dải ngày và dung lượng đĩa.
2. Chọn một cửa sổ nhỏ để thử trước, nhất là với anomalies vì nó phụ thuộc curated history trước snapshot day.
3. Chạy backfill qua Airflow UI/CLI theo cú pháp phiên bản Airflow đang pin.
4. Giữ `max_active_runs=1` cho dải lịch sử; kiểm tra ngày no-data được skip.
5. Sau mỗi cửa sổ, kiểm tra partition và metrics trước khi mở rộng dải ngày.

Ví dụ khái niệm (xác nhận tên DAG/cú pháp theo image đang chạy):

```powershell
docker compose exec airflow-scheduler airflow dags backfill ecommerce_daily_etl `
  --start-date 2011-12-01 --end-date 2011-12-09
```

Không chạy đồng thời hai backfill ghi cùng partition.

## Backup và restore

### Backup PostgreSQL

Backup metadata phải nằm ngoài Docker named volume và được lưu theo retention do nhóm chốt. Thực hiện khi biết credential/database name từ `.env`:

```powershell
New-Item -ItemType Directory -Force backups | Out-Null
docker compose exec -T postgres pg_dump -U <db-user> -Fc <airflow-db> `
  > backups/airflow_metadata_YYYY-MM-DD.dump
```

Thay placeholder bằng biến thực tế, không chép password vào history shell. Mã hóa hoặc lưu backup ở vị trí được phê duyệt nếu chứa metadata nhạy cảm.

### Backup dữ liệu

`data/` trên host chỉ là source seed, không chứa đầy đủ output runtime. Cần snapshot/backup named volume `pipeline_data`, gồm raw, curated, analytics và audit; ví dụ có thể dùng một container tạm mount volume này để tạo archive ra thư mục `backups/` trên host. Retention raw và curated cần được nhóm xác nhận theo nhu cầu audit/reprocessing; không dùng `git clean` để dọn dữ liệu runtime.

### Restore drill

Restore chỉ vào stack thay thế hoặc sau khi stack được dừng và có phê duyệt, vì nó ghi đè metadata hiện có. Quy trình tối thiểu:

1. Ghi lại `docker compose ps` và tạo backup hiện tại.
2. Dừng services Airflow để tránh ghi mới.
3. Khôi phục dump bằng `pg_restore` đúng database/version.
4. Khởi động stack, xác nhận UI và metadata expected.
5. Ghi kết quả drill: ngày, dump, người thực hiện và kết quả.

Lệnh restore chính xác sẽ được cập nhật sau khi Compose chốt tên biến database và đã được thử E2E; không chạy lệnh restore mẫu chưa được xác nhận.

## Retention, metadata và nâng cấp

- Hàng tháng: review failed runs, retry rate, task duration, disk/volume usage và backup restore.
- Chỉ chạy `airflow db clean` sau backup và retention window được phê duyệt; thử trước trên metadata backup/stack thử nghiệm.
- Pin Airflow, Spark và provider versions. Upgrade: backup → test image/Compose → test DAG/spark-submit → lên stack chính → theo dõi → rollback nếu cần.
- Khi cập nhật DAG/scripts: merge code đã review, build/restart service cần thiết, kiểm tra DAG import và chạy một logical date test. Không thay đổi source data trong lúc không có backup.

## Nhật ký vận hành

Ghi ticket/log cho backfill, clear/rerun bất thường, thay đổi secret/version, backup/restore và cleanup metadata. Mỗi bản ghi cần có thời gian, người thực hiện, environment, logical dates, lý do, lệnh/PR liên quan và kết quả xác nhận.

## Phần cần xác nhận sau E2E

Trước handoff, bổ sung lịch backup, retention (ngày), nơi lưu backup, SLA/alert channel, lệnh restore đã thử, Airflow CLI version và quy trình rollback image.
