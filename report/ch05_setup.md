# Chương 5. Cài đặt

> Người viết: TV4 Nguyễn Quốc Cường · Jira [BIG-55](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-55) · Nguồn: `docker-compose.yml`, `docker/*/Dockerfile`, `Makefile`, `run.py`, `README.md`, `docs/runbook.md`.

## 5.1. Môi trường triển khai

Toàn bộ hệ thống chạy bằng **Docker Compose trên một máy**. Đây là hạn chế đã biết: ba broker Kafka và hai worker Spark chia chung CPU, RAM và đĩa (thảo luận ở chương 8). Yêu cầu tối thiểu: RAM ≥ 16 GB, đĩa trống ≥ 40 GB, Docker Compose v2, Python 3.11+ trên host để chạy simulator và `run.py`.

Hình 5.1: `docs/architecture.png`, sơ đồ thành phần và luồng dữ liệu (vẽ lại bằng `python docs/render_architecture.py`).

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
| Thí nghiệm | `bench`, `bench-e3`, `bench-e4b`, `bench-e5` | chạy E1–E5, ghi `benchmarks/results/ingestion_runs.csv`, tính trung bình và vẽ hình |

## 5.5. Trình tự chạy

```powershell
copy .env.example .env; pip install -r requirements.txt
python run.py up              # core + monitoring, đợi healthy
python run.py init-lake; python run.py topics; python run.py sink
python run.py download; python run.py upload
$env:DAY="2019-11-01"; $env:SPEED="100"; python run.py replay   # terminal 1
python run.py stream                                              # terminal 2
python run.py verify          # bảng đối soát ngày DAY
```

Chi tiết từng bước, kết quả kiểm chứng và xử lý lỗi: `README.md` (Chạy nhanh) và `docs/runbook.md`.

## 5.6. Giám sát

Prometheus scrape mỗi 5 s các endpoint `/metrics`: kafka-exporter (offset, lag theo partition, số broker), Collector API (`collector_batch_delivery_seconds`), simulator (`simulator_events_*`, cổng 8001 trên host), Spark driver (`clickflow_stream_*`, cổng 8002) và MinIO.

Dashboard Grafana **"Ingestion health"** (`src/monitoring/grafana/ingestion_health.json`, tự load khi `make up`, http://localhost:3000) gồm: sự kiện/s vào Kafka và vào bronze/quarantine; consumer lag theo partition; độ trễ ACK p50/p95; bản ghi quarantine theo luật; số broker đang sống; trạng thái scrape; thời gian micro-batch Spark. Ngoài ra: Kafka UI (8080), Spark UI (8090), MinIO Console (9003).

Hình 5.2 (chờ chụp khi chạy demo): `report/figures/ch05_grafana_ingestion_health.png`.
