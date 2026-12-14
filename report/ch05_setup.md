# Chương 5. Cài đặt


## 5.1. Môi trường triển khai

Toàn bộ hệ thống chạy bằng **Docker Compose trên một máy**. Đây là hạn chế đã biết: ba broker Kafka và hai worker Spark chia chung CPU, RAM và đĩa (thảo luận ở chương 8). Yêu cầu tối thiểu: RAM ≥ 16 GB, đĩa trống ≥ 40 GB, Docker Compose v2, Python 3.11+ trên host để chạy simulator và `run.py`.

![Hình 5.1. Kiến trúc triển khai và các đường truyền sự kiện](../docs/architecture.png)

## 5.2. Thành phần và phiên bản ghim

| Thành phần | Image / phiên bản | Ghi chú |
|---|---|---|
| Kafka (3 broker KRaft) | `apache/kafka:3.8.1` | heap 512 MB/broker, `auto.create.topics=false` |
| Kafka UI | `provectuslabs/kafka-ui:v0.7.2` | cổng 8080 |
| Kafka Connect + S3 Sink | `confluentinc/cp-kafka-connect:7.7.1` + `kafka-connect-s3:10.5.13` | `configs/connect/s3-sink.json` |
| Collector API | `python:3.11-slim` (FastAPI) | `docker/collector/Dockerfile` |
| Spark | `apache/spark:3.5.3-scala2.12-java17-python3-ubuntu@sha256:a1f2…` + Delta 3.2.1, hadoop-aws 3.3.4, aws-java-sdk-bundle 1.12.262, spark-sql-kafka 3.5.3 | 1 master + 2 worker × (2 core, 2 GB) |
| MinIO | `cgr.dev/chainguard/minio@sha256:2136…` | ghim theo digest, cổng host 9002/9003 |
| Prometheus | `prom/prometheus:v2.55.1` | profile `monitoring`, scrape 5 s |
| kafka-exporter | `danielqsj/kafka-exporter:v1.8.0` | lag và offset theo partition |
| Grafana | `grafana/grafana:11.3.0` | dashboard tự provision |

Image Spark và MinIO được ghim theo digest; jar Hadoop/AWS phải khớp Hadoop 3.3.4 của Spark 3.5.3, nếu lệch sẽ gặp `ClassNotFoundException ... S3AFileSystem` (runbook, mục *Lỗi thường gặp*).

## 5.3. Cấu hình

| File | Nội dung |
|---|---|
| `configs/pipeline.yaml` | simulator (file nguồn, chunk, metrics_port 8001), Kafka producer (`acks=all`, idempotence, lz4), stream (trigger, watermark, đường dẫn lake, metrics_port 8002) |
| `configs/kafka_topics.yaml` | `ecom.events.raw`: 6 partition, RF 3, `min.insync.replicas=2`, retention 1 GB/partition, 7 ngày |
| `configs/spark-defaults.conf` | S3A endpoint MinIO, Delta extensions, timezone UTC |
| `configs/prometheus.yml` | job scrape kafka-exporter, collector-api, simulator (host), Spark driver, MinIO |
| `configs/grafana/provisioning/` | datasource Prometheus, provider dashboard từ `src/monitoring/grafana/` |
| `.env` (từ `.env.example`) | tài khoản MinIO, tên bucket `lake` |

## 5.4. Makefile và `run.py`

Mọi lệnh gọi qua `run.py` nên chạy được cả trên Windows không có GNU Make: `make <target>` tương đương `python run.py <target>`. Tham số truyền qua biến môi trường (`DAY`, `SPEED`, `WORKERS`, `MODE`, `AUDIT_MANIFEST`). Job Spark chạy bằng `spark-submit` trong container `spark-master`, nên host không cần Java hay Spark.

| Nhóm | Target | Việc làm |
|---|---|---|
| Hạ tầng | `up`, `up-core`, `up-storage`, `up-stream`, `down` | bật toàn bộ stack / bản rút gọn cho máy yếu / tắt |
| Dữ liệu | `download`, `upload`, `sample` | Kaggle → `data/raw/` → `lake/raw/csv/`; cắt mẫu 100k |
| Lake | `init-lake`, `maintenance` | tạo bảng Delta C4/C5; OPTIMIZE ZORDER + VACUUM |
| Luồng | `topics`, `replay`, `stream`, `stream-drain`, `sink` | tạo topic; phát lại ngày `DAY` với `SPEED`; Spark → bronze; Connect S3 Sink |
| Kiểm chứng | `verify`, `verify-sample`, `test`, `test-*` | đối soát theo ngày (exit 2 nếu lệch); unit/integration test |
| Thí nghiệm | `bench`, `bench-e3`, `bench-e4b`, `bench-e5` | chạy E1–E5, tổng hợp vào `benchmarks/results/consolidated/ingestion_runs.csv`, tính trung bình và vẽ hình |

## 5.5. Trình tự chạy luồng Kafka

Chạy từ thư mục gốc trên môi trường riêng. Với máy mới, tạo `.env` và thiết lập thông tin MinIO như phụ lục H. Trước khi đo một ngày, kiểm tra topic, bảng đích và checkpoint cùng thuộc một lượt chạy. Dữ liệu cũ trong cùng phạm vi có thể làm sai phép đếm.

```powershell
python run.py up
python run.py init-lake
python run.py topics
python run.py sink
python run.py download
python run.py upload
```

**Lượt nghiệm thu bảy ngày.** Dùng môi trường riêng có topic rỗng, bảng và checkpoint riêng. Đặt CSV tháng tại `data/raw/2019-Nov.csv` và bản giống hệt trên MinIO. Bật `python run.py stream` với nguồn Kafka, sau đó chạy `python run.py replay-week` ở cửa sổ khác. Khi Spark xử lý hết dữ liệu, tạo manifest với `--days 2019-11-01..2019-11-07`, số ACK thực tế và log của từng driver. Chạy verify lần lượt với từng giá trị DAY trong tuần. Để kiểm tra bộ kết quả có sẵn, dùng `python -m benchmarks.check_demo_week`.

Để tái lập một ngày theo cách hữu hạn, phát xong rồi dùng `stream-drain` để xử lý đến offset cuối đã có. Cách này giúp xác định ranh giới lần chạy. Khi cần đo độ trễ lúc đang phát, phải khởi động `python run.py stream` trước và dùng terminal khác để phát dữ liệu.

```powershell
$env:DAY = "2019-11-01"
$env:SPEED = "100"
New-Item -ItemType Directory -Force data/verify
python run.py replay
python run.py stream-drain 2>&1 | Tee-Object -FilePath data/verify/driver.log
```

Đọc số `delivered` từ dòng `done` trong log simulator. Với lượt sạch ngày 01/11 đã ghi nhận, con số này là 1.445.360. Khi chạy lại, chỉ dùng giá trị đo được của lượt hiện tại. Lệnh dưới minh họa với số liệu ngày đầu, sử dụng PowerShell 7 để lưu log UTF-8.

```powershell
python -m benchmarks.demo_audit --days 2019-11-01 --sent 1445360 --log data/verify/driver.log --out data/verify/audit.json
$env:AUDIT_MANIFEST = "data/verify/audit.json"
python run.py verify
```

Nếu chương trình tạo manifest báo lỗi, kiểm tra lại số ACK, dữ liệu đến muộn và log của tất cả các lần phục hồi trước khi chạy verify. Phép đo có chèn lỗi dùng bộ kiểm tra E6 riêng vì các bản ghi chèn thêm nằm ngoài CSV nguồn.

## 5.6. Giám sát

Prometheus scrape mỗi 5 s các endpoint `/metrics`: kafka-exporter (offset, lag theo partition, số broker), Collector API (`collector_batch_delivery_seconds`), simulator (`simulator_events_*`, cổng 8001 trên host), Spark driver (`clickflow_stream_*`, cổng 8002) và MinIO.

Dashboard Grafana **"Ingestion health"** (`src/monitoring/grafana/ingestion_health.json`, tự load khi `make up`, http://localhost:3000) gồm: sự kiện/s vào Kafka và vào bronze/quarantine; consumer lag theo partition; độ trễ ACK p50/p95; bản ghi quarantine theo luật; số broker đang sống; trạng thái scrape; thời gian micro-batch Spark. Ngoài ra: Kafka UI (8080), Spark UI (8090), MinIO Console (9003).

Hình 7.1 ghi nhận hoạt động của dashboard trong lượt phát trực tiếp. Panel độ trễ HTTP chỉ có dữ liệu khi gửi qua Collector. Lag theo consumer group phản ánh các nhóm có commit offset, còn Spark lưu tiến độ trong checkpoint.

## 5.7. Chẩn đoán khi triển khai

| Dấu hiệu | Điểm kiểm tra | Cách xử lý và xác nhận |
|---|---|---|
| MinIO không khởi động được | Xem cổng host 9002 và 9003 có đang được dùng | Đổi ánh xạ phía host cùng endpoint của simulator. Kiểm tra dịch vụ healthy và đọc lại danh sách bucket. |
| Broker thoát với mã 137 | Kiểm tra mức sử dụng RAM và log Docker | Giải phóng tài nguyên của ứng dụng đang cạnh tranh, chạy cấu hình gọn và đợi đủ ba broker trước khi phát tiếp. |
| Spark dừng giữa lượt nạp | Xem batch cuối đã commit, checkpoint và offset Kafka | Giữ nguyên đường dẫn bảng và checkpoint. Giảm số offset mỗi batch nếu thiếu RAM. Xác nhận ID truy vấn, số dòng và ID duy nhất sau phục hồi. |
| Verify trả mã 2 | Kiểm tra ngày, phiên bản Delta, manifest và bản ghi chưa gán ngày | Xác minh log đúng phạm vi trước khi kết luận mất dữ liệu. Xem đối chiếu E6 ở mục 6.8. |

Hướng dẫn chi tiết nằm trong [runbook của ClickFlow](../docs/runbook.md).
