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
| 7.1 Grafana "Ingestion health" khi replay | `report/figures/ch07_grafana_during_replay.jpg` (11/12/2026) | có |
| 7.2 Grafana toàn bộ lần chạy 01/11 (gồm khoảng gián đoạn do hết RAM) | `report/figures/ch07_grafana_full_run.jpg` | có |
| 7.2b Grafana khi tắt 1 broker | `report/figures/ch07_grafana_broker_down.png` | chờ quay demo |
| 7.3 Kafka UI topic `ecom.events.raw` | `docs/kafka-ui-20261208.png` (đã có, TV2) | có |
| 7.4 MinIO bronze/quarantine | `report/figures/ch07_minio_lake.png` | chờ |
| 7.5 Kết quả `make verify` | CSV `benchmarks/results/verification-20261211/verify-2019-11-01.csv`, `benchmarks/results/demo-week-20261211/reconcile.csv` | có (bảng 7.1) |

## 7.3. Kết quả `make verify`

Bảng 7.1. Đối soát theo ngày trên stack thật. Nguồn: `benchmarks/results/demo-week-20261211/reconcile.csv` (TV1, 11/12/2026); dòng 01/11 được TV4 chạy lại độc lập trên namespace riêng và cho cùng kết quả (`benchmarks/results/verification-20261211/`).

| event_date | rows_source | rows_bronze | rows_quarantine | duplicates_dropped | match |
|---|---:|---:|---:|---:|---|
| 2019-11-01 | 1.445.360 | 1.445.360 | 0 | 0 | true |
| 2019-11-02 | 1.555.538 | 1.555.538 | 0 | 0 | true |
| 2019-11-03 | 1.567.774 | 1.567.774 | 0 | 0 | true |
| 2019-11-04 | 1.793.128 | 1.793.128 | 0 | 0 | true |
| 2019-11-05 | 1.717.244 | 1.717.244 | 0 | 0 | true |
| 2019-11-06 | 1.694.821 | 1.694.821 | 0 | 0 | true |
| 2019-11-07 | 1.796.833 | 1.796.833 | 0 | 0 | true |
| **Tổng** | **11.570.698** | **11.570.698** | **0** | **0** | **7/7** |

Cả hai lần chạy đều gặp driver Spark hết RAM (VM Docker ~7,5–7,8 GB) và resume từ checkpoint với `max_offsets_per_trigger` 100.000. Kết quả vẫn khớp, đây là minh chứng thêm cho E4b. Khi quay video nên tắt các stack khác và đặt `max_offsets_per_trigger` 100.000 ngay từ đầu.
