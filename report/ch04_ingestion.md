# Chương 4 — Thiết kế tầng ingestion

Phần TV2, [BIG-53](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-53). Phần này đi cùng [cơ sở Kafka](ch02_kafka.md), `contracts/` và phần thiết kế Storage của TV3.

## 4.1. Ranh giới và luồng dữ liệu

```mermaid
flowchart LR
  CSV[CSV theo C1] --> SIM[Simulator: ID ổn định, thời gian UTC]
  SIM --> PROD[EventProducer: confluent-kafka]
  SIM --> API[Collector: POST /events theo C2]
  PROD --> KAFKA[ecom.events.raw: JSON C3]
  API --> KAFKA
  KAFKA --> CONNECT[Kafka Connect S3 Sink]
  CONNECT --> RAW[MinIO raw/ecom.events.raw/]
  KAFKA --> SPARK[Spark: kiểm tra chất lượng và khử trùng]
  SPARK --> BRONZE[Delta bronze/events: C4]
  SPARK --> QUARANTINE[Delta quarantine/events: C5]
```

Nguồn CSV gốc nằm ở `lake/raw/csv/`. Connector chỉ ghi nhánh `raw/ecom.events.raw/`, vì vậy đăng ký sink không ghi đè file CSV đầu vào. Spark đọc Kafka trực tiếp; raw JSON là nhánh lưu song song, không phải bước bắt buộc nằm giữa Kafka và bronze.

| Giao diện | Chủ thể gửi → nhận | Định nghĩa và trách nhiệm |
|---|---|---|
| C1 | Dữ liệu nguồn → Simulator | 9 cột CSV, kiểu bigint không qua float, thời gian UTC |
| C2 | Simulator HTTP → Collector | Lô 1–500 phần tử, HTTP 202/400/503 và lỗi có index |
| C3 | Producer/Collector → Kafka/Storage | JSON UTF-8 đủ 12 trường, key là `user_id` |
| C4 | Storage → Processing | 14 cột dữ liệu + `event_date`, duy nhất theo `event_id` |
| C5 | Storage → kiểm tra chất lượng | Payload gốc, lý do lỗi, partition/offset, thời điểm nhận |

## 4.2. Cấu hình topic và cụm

| Tham số | Giá trị dự án | Lý do/giới hạn |
|---|---|---|
| Kafka | `apache/kafka:3.8.1`, 3 broker/controller | Mô phỏng phân tán trên một máy Docker |
| Heap mỗi broker | 512 MiB | Kiểm soát tài nguyên cho cả stack |
| Topic mặc định | `ecom.events.raw` | Điểm giao C3 dùng chung |
| Partition | 6 | Mặc định; E2 so sánh 1/3/6/12 trên topic riêng |
| Replication factor / minimum ISR | 3 / 2 | Kết hợp `acks=all` để kiểm tra mất một broker |
| `retention.bytes` | 1.073.741.824/partition | Chính sách dung lượng, không phải quota tức thời |
| `retention.ms` | 604.800.000 | 7 ngày; giới hạn dung lượng hoặc thời gian có thể xóa log trước |
| `segment.bytes` | 268.435.456 | Retention tác động theo segment, không từng bản tin |

`python run.py topics` (hoặc `make topics`) đọc `configs/kafka_topics.yaml`. Chạy lại phải xác nhận topic có đúng số partition, số replica và các giá trị cấu hình đã khai báo. Nếu khác, chương trình báo drift và thoát lỗi; không tự xóa hoặc thay đổi topic có dữ liệu. E2 dùng `python -m src.ingestion.create_topics --topic <tên-riêng> --partitions <n>` để tách từng phép đo.

Sau khi tạo mới, công cụ chờ metadata của topic sẵn sàng qua từng broker trong hai lượt liên tiếp, kiểm tra đúng broker trả lời, đủ partition, leader và ISR tối thiểu. Thời hạn hữu hạn được dùng chung cho cả hàng rào; timeout hoặc lỗi quyền truy cập làm lệnh thất bại. Topic đã tồn tại vẫn theo đường kiểm tra cấu hình và drift. Cùng helper được bộ benchmark sử dụng trước khi phát dữ liệu, vì ACK tạo topic chưa chứng minh metadata đã lan tới mọi broker.

Các listener host và Docker được công bố riêng. Readiness kiểm tra API broker trước khi dịch vụ phụ thuộc khởi động; kiểm tra quorum bổ sung bằng chứng metadata có đủ ba voter. Kafka UI phục vụ quan sát, còn kết luận thực nghiệm dựa trên metadata, acknowledgement và đối soát.

## 4.3. Producer và danh tính sự kiện

Simulator chịu trách nhiệm tạo `event_id` ổn định từ dữ liệu nguồn và bổ sung `source_file`, `produced_at`. Producer bảo toàn payload/key, đọc cấu hình nén/gom lô từ `pipeline.yaml` và phục vụ callback qua `poll()`/`flush()`. Việc thêm dữ liệu vào hàng đợi client chưa phải xác nhận từ Kafka. Bộ đếm delivered chỉ tăng sau callback thành công; lỗi enqueue, delivery hoặc flush còn pending phải được báo ra.

`send_raw` được giữ để thí nghiệm chất lượng có thể chủ động gửi payload hỏng. Đây là đường tiêm lỗi có kiểm soát; không được diễn giải là kiểm tra C3 đã thành công. Đường Collector kiểm tra toàn bộ lô theo C3 trước khi enqueue.

Hai client dùng cùng khóa UTF-8 và Murmur2: producer confluent-kafka đặt mặc định `murmur2_random` để khớp aiokafka. Các giá trị mặc định là idempotence bật, `acks=all`, `lz4`, `linger.ms=20`, `batch.size=262144`. So sánh `acks=1` trong E1 phải tắt idempotence một cách tường minh và ghi rõ bảo đảm khác nhau. Kết quả nhanh hơn của cấu hình yếu hơn không tự động trở thành cấu hình mặc định.

## 4.4. Collector API và lỗi từng lô

Lô HTTP phải là mảng JSON có 1–500 phần tử. Mỗi sự kiện đủ 12 trường C3, từ chối trường dư và kiểu sai. Ba trường nullable (`category_code`, `brand`, `user_session`) vẫn có mặt; `null` khác với thiếu khóa. `category_id` giữ nguyên số nguyên 64 bit để tránh mất chữ số khi qua float hoặc JavaScript Number.

| Kết quả | Ý nghĩa đối với client | Bằng chứng cần kiểm thử |
|---|---|---|
| `400 {errors}` | Lỗi toàn lô hoặc từng sự kiện; chưa gửi phần tử nào | Lỗi phần tử xác định cột có `index`, `field`, `message`; lỗi toàn lô chỉ bắt buộc `index`, `message`, index -1 |
| `202 {accepted}` | Tất cả sự kiện hợp lệ và đã được Kafka xác nhận | accepted bằng kích thước lô |
| `503` | Không xác nhận được toàn bộ việc gửi | Có thể đã gửi một phần; giữ `event_id` khi retry |

Tính nguyên tử của kiểm tra đầu vào không phải giao dịch nguyên tử của Kafka. Nếu cần bảo đảm giao dịch cho cả lô, phải thiết kế thêm transaction và cấu hình consumer phù hợp. Thiết kế này dùng idempotent producer và cơ chế khử trùng sự kiện của Storage; không tuyên bố tự động đúng một lần xuyên suốt mọi lần HTTP retry. `/health` phản ánh tiến trình API sống; `/metrics` xuất các số đo Prometheus.

## 4.5. Kafka Connect và vùng raw

Sink dùng REST API của Connect để đăng ký/cập nhật cấu hình theo tên ổn định, sau đó chờ cả connector và task vào trạng thái RUNNING. MinIO dùng endpoint nội bộ `http://minio:9000` cùng path-style access; thông tin đăng nhập lấy từ môi trường Compose.

Bản lưu JSON gzip nằm dưới `lake/raw/ecom.events.raw/dt=YYYY-MM-dd/hour=HH/`, phân vùng theo giờ tiếp nhận. Kiểm tra cần thấy object, giải nén được, giữ đủ ID và đối chiếu với các offset Kafka đã đọc. Trạng thái RUNNING hoặc có một file không thay thế phép đối soát số bản tin.

## 4.6. Cách đánh giá và giới hạn suy luận

Baseline dùng công cụ chuẩn Kafka, còn E1 dùng client Python; hai phép đo phải ghi rõ record size, số sự kiện, nén, acks và cửa sổ thời gian. E2 so sánh số partition và worker bằng tốc độ ghi bronze/lag thật, không đổi tên throughput producer thành throughput Storage. E4a giữ tải trong lúc một broker dừng, phục hồi broker và đối chiếu các tập ID.

Xem [bảng số liệu và phương pháp đối soát](ch06_ingestion_experiments.md). Nguồn đầu vào sẵn có là mẫu hữu hạn 100.000 dòng ngày 01/11/2019. Phép đo trên mẫu này không đại diện cho toàn bộ một ngày hay 67 triệu dòng của mức Full. Cấu hình phần cứng, dữ liệu đầu vào, SHA-256, số lần lặp và log gốc được giữ cùng kết quả; số liệu và nhận xét định lượng nằm trong phần thực nghiệm ingestion đi kèm.
