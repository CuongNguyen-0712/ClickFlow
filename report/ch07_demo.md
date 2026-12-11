# Chương 7. Demo

> Người viết: TV4 Nguyễn Quốc Cường (kịch bản), TV1 (video, [BIG-57](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-57)) · Jira [BIG-55](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-55).
> Ảnh và kết quả `make verify` **chưa chụp/chạy**; các ô *chờ* điền khi quay demo trên stack thật, không dùng ảnh minh hoạ thay thế.

## 7.1. Kịch bản (5–7 phút)

| Phút | Thao tác | Màn hình | Thông điệp |
|---|---|---|---|
| 0:00 | `python run.py up`; `docker compose ps` | terminal | Toàn bộ stack bằng một lệnh, mọi service healthy |
| 0:45 | Mở Kafka UI: topic `ecom.events.raw` | Kafka UI :8080 | 6 partition, RF 3, minISR 2 |
| 1:15 | `DAY=2019-11-01 SPEED=100 python run.py replay` và `python run.py stream` | 2 terminal | Simulator phát lại theo `event_time`; Spark ghi bronze mỗi 10 s |
| 2:00 | Grafana "Ingestion health" | Grafana :3000 | Kafka và bronze cùng tốc độ, lag nhỏ, quarantine theo luật |
| 3:00 | `docker compose stop kafka-2`, đợi 30 s, `start kafka-2` | Grafana: số broker 3 → 2 → 3 | Vẫn ghi được với 2 broker (minISR 2); không mất dữ liệu (E4a) |
| 4:00 | MinIO Console: `lake/bronze/events/event_date=2019-11-01/`, `lake/quarantine/` | MinIO :9003 | Delta partition theo ngày; bản hỏng nằm riêng kèm `error_reason` |
| 5:00 | `python run.py verify` (kèm `AUDIT_MANIFEST` nếu có) | terminal | Bảng `event_date,rows_source,rows_bronze,rows_quarantine,duplicates_dropped,match` |
| 6:00 | Tóm tắt 4 câu hỏi và số liệu ch.6 | slide | — |

## 7.2. Ảnh minh chứng (chờ chụp)

| Hình | File | Trạng thái |
|---|---|---|
| 7.1 Grafana "Ingestion health" khi replay | `report/figures/ch07_grafana_ingestion.png` | chờ |
| 7.2 Grafana khi tắt 1 broker | `report/figures/ch07_grafana_broker_down.png` | chờ |
| 7.3 Kafka UI topic `ecom.events.raw` | `docs/kafka-ui-20261208.png` (đã có, TV2) | có |
| 7.4 MinIO bronze/quarantine | `report/figures/ch07_minio_lake.png` | chờ |
| 7.5 Kết quả `make verify` 01/11/2019 | `report/figures/ch07_verify.png` + CSV trong `benchmarks/results/verification/` | chờ |

## 7.3. Kết quả `make verify`

*Chờ chạy trên stack có bronze đầy đủ ngày 01/11/2019.* Lần kiểm chứng trước (runbook, mục *Đối soát SQL*) chạy trên bảng chính đang rỗng và không có manifest drop count nên `match=false`, exit 2 (đúng thiết kế). Lần đó không phải kết quả demo.
