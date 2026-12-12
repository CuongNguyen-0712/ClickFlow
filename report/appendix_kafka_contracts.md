# Phụ lục — Cấu hình Kafka và giao diện C1–C5

[BIG-58](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-58), đối chiếu bộ thay đổi TV2 ngày 08/12/2026. Nguồn chuẩn là các file trong `configs/`, `contracts/` và `src/common/schemas.py`; phụ lục giải thích giao diện để review chéo, không thay thế schema máy đọc.

## A. Cấu hình Kafka

| Phần | Giá trị | Nguồn |
|---|---|---|
| Broker/controller | 3 node KRaft: 1, 2, 3 | `docker-compose.yml` |
| Listener host | `localhost:29092,localhost:29093,localhost:29094` | Compose; `pipeline.yaml:kafka` |
| Listener Docker | `kafka-1:9092,kafka-2:9092,kafka-3:9092` | Compose; `pipeline.yaml:kafka` |
| Topic | `ecom.events.raw` | `configs/kafka_topics.yaml` |
| Partition / RF / minimum ISR | 6 / 3 / 2 | `configs/kafka_topics.yaml` |
| Retention bytes / time | 1 GiB mỗi partition / 7 ngày | `configs/kafka_topics.yaml` |
| Segment | 256 MiB | `configs/kafka_topics.yaml` |
| Producer | idempotence, `acks=all`, `lz4` | `pipeline.yaml:producer` |
| Gom lô | `linger.ms=20`, `batch.size=262144` | `pipeline.yaml:producer` |
| Key | `str(user_id).encode('utf-8')` | Producer và Collector |
| Hash phân partition | Java-compatible Murmur2 cho hai đường nạp | Producer mặc định `murmur2_random`; aiokafka DefaultPartitioner |
| C2 max batch | 500 | `pipeline.yaml:collector` và `collector_openapi.yaml` |

Không chép giá trị bí mật vào báo cáo. Compose lấy thông tin đăng nhập MinIO/Grafana từ môi trường. Kafka log của môi trường đồ án là ephemeral theo cấu hình hiện tại; xóa container không phải phép kiểm tra độ bền của object MinIO/Delta. Không dùng `down -v` cho một phép đo.

Công cụ tạo topic kiểm tra cấu hình đã có và báo drift; nó không tự xóa topic. E2 tạo topic riêng vì Kafka không giảm số partition tại chỗ. Địa chỉ bootstrap và advertised listener đều phải truy cập được từ vị trí client.

## B. C1 — CSV nguồn

Nguồn: `contracts/source_csv.yaml`, thứ tự cột khớp `schemas.SOURCE_COLUMNS`.

| Trường | Kiểu Spark | Nullable | Ràng buộc/giao diện |
|---|---|---|---|
| `event_time` | timestamp | Không | `yyyy-MM-dd HH:mm:ss UTC` trong CSV |
| `event_type` | string | Không | view/cart/purchase |
| `product_id` | bigint | Không | Giữ số nguyên, không đọc qua float |
| `category_id` | bigint | Không | Có thể 19 chữ số |
| `category_code` | string | Có | Ô trống được chuẩn hóa thành null |
| `brand` | string | Có | Ô trống được chuẩn hóa thành null |
| `price` | double | Không | Trên đường hợp lệ: hữu hạn, không âm |
| `user_id` | bigint | Không | Cơ sở tạo Kafka key |
| `user_session` | string | Có | UUID hoặc null |

## C. C2 — Giao diện HTTP

Nguồn: `contracts/collector_openapi.yaml` và `tests/test_collector_api.py`.

`POST /events` nhận mảng 1–500 object C3. Kiểm tra toàn bộ lô trước khi enqueue; bất kỳ lỗi schema nào trả `400 {errors:[{index,field,message}]}` và không gửi phần tử nào. `field` chỉ có khi xác định được cột; lỗi toàn lô bắt buộc `index`, `message`, với `index=-1`. `202 {accepted:n}` chỉ trả khi đủ n sự kiện được Kafka xác nhận. `503` báo không xác nhận được cả lô; một phần có thể đã vào Kafka. Client retry phải giữ nguyên `event_id`, và downstream khử trùng bằng ID đó.

`GET /health` kiểm tra API sống, độc lập với việc Kafka có sẵn. `GET /metrics` xuất Prometheus. Không suy ra readiness Kafka từ HTTP 200 của `/health`.

## D. C3 — Bản tin Kafka

Nguồn: `contracts/event.schema.json`, `schemas.EVENT_COLUMNS`, kiểm thử schema và Collector.

C3 chứa chín trường C1 cùng ba trường dưới đây. Tất cả 12 khóa đều có mặt, kể cả khóa có giá trị null; từ chối trường dư. JSON UTF-8 giữ số nguyên signed 64 bit. Trình kiểm tra JSON Schema phải bật format checking cho timestamp và UUID.

| Trường bổ sung | Kiểu wire | Nullable | Ý nghĩa |
|---|---|---|---|
| `event_id` | string không rỗng | Không | Danh tính ổn định khi retry/replay |
| `source_file` | string không rỗng | Không | File nguồn; Storage dùng đối chiếu thời gian sự kiện |
| `produced_at` | date-time có múi giờ | Không | Thời điểm gửi để đo độ trễ |

Producer không tự tạo một `event_id` mới cho mỗi lần thử. Key không phải event_id: nhiều hành vi của cùng người dùng dùng chung `user_id`, còn mỗi sự kiện có ID riêng. Đường `send_raw` dành cho tiêm lỗi E6 có thể cố ý vi phạm C3. C5 mô tả cách giữ payload và phân loại lỗi theo các luật chất lượng. Bộ phân loại Storage được review chưa cưỡng chế đầy đủ C3 mới: thiếu khóa nullable hoặc event_id rỗng có thể được chấp nhận; xem gap cụ thể trong review_ingestion_boundaries.md.

## E. C4 — Delta bronze

Nguồn: `contracts/bronze_events.yaml`. C4 có 14 cột dữ liệu và một cột phân vùng, tổng cộng 15 cột vật lý.

| Nhóm | Trường |
|---|---|
| 9 cột nguồn | Giữ tên/kiểu/nullable của C1 |
| Danh tính | `event_id:string`, không null |
| Vị trí Kafka | `kafka_partition:int`, `kafka_offset:bigint`, không null |
| Thời gian nạp | `produced_at:timestamp` nullable, `ingested_at:timestamp` không null |
| Phân vùng | `event_date:date = to_date(event_time)` theo UTC |

`source_file` thuộc C3 và không nằm trong 14 cột C4. `produced_at` là bắt buộc ở C3 mới nhưng nullable ở bảng C4 hiện có; không tự thay đổi schema Delta lịch sử. Metadata partition/offset thực phải không âm. Chế độ sample có bảng riêng và ngoại lệ -1 được khai báo trong C4.

Khóa duy nhất logic là `event_id`. Watermark một giờ giới hạn trạng thái xử lý; riêng watermark không ngăn một lần replay muộn hơn. Hợp đồng yêu cầu sink/đối soát duy trì tính duy nhất toàn bảng. Delta không cung cấp unique constraint tự động cho cột này.

## F. C5 — Delta quarantine

Nguồn: `contracts/quarantine_events.yaml`. C5 có năm cột dữ liệu và `ingest_date` làm cột phân vùng, tổng cộng sáu cột vật lý.

| Trường | Kiểu | Nullable | Ý nghĩa |
|---|---|---|---|
| `payload` | string | Có | Chuỗi UTF-8 gốc; tombstone có thể null |
| `error_reason` | string | Không | Một lý do ưu tiên cao nhất |
| `kafka_partition` | int | Không | Partition gốc |
| `kafka_offset` | bigint | Không | Offset gốc |
| `ingested_at` | timestamp | Không | Thời điểm xử lý lỗi |
| `ingest_date` | date | Theo schema lịch sử | Suy từ ingested_at, invariant giá trị không null |

Thứ tự luật: parse_error → bad_event_time → bad_event_type → missing_id → negative_price. Các ngoại lệ của luật parse được nêu trong C5 để lỗi thời gian hoặc ID không bị gắn nhãn sai. Một message lỗi chỉ có một dòng quarantine. Payload không được serialize lại làm mất khoảng trắng/thứ tự key/JSON hỏng. Khử trùng quarantine dùng partition+offset trong cùng topic; hai offset khác nhau vẫn là hai message.

Sự kiện hợp lệ bị trùng `event_id` được bỏ qua và đếm, không ghi thành lỗi quarantine. Đây là khác biệt quan trọng khi đọc số liệu E4/E6.

## G. Bản đồ kiểm tra chéo

| Ranh giới | Các điểm phải đối chiếu | Tài liệu review |
|---|---|---|
| TV1 ↔ TV2 | ID ổn định, key UTF-8, C3 đủ khóa, 202/400/503, kết thúc flush | `review_ingestion_boundaries.md` |
| TV2 ↔ TV3 | JSON/type64bit/null, metadata Kafka, source_file/time, khử trùng replay | `review_ingestion_boundaries.md` |
| TV3 ↔ TV4 | Metric, offset/ID audit, đường lake, bằng chứng thay vì chỉ đếm dòng | `review_ingestion_boundaries.md` |

Trạng thái phê duyệt C4 và C5 được theo dõi trong biên bản bàn giao của nhóm.

## H. Hướng dẫn kiểm tra từ gói nộp

Giải nén gói ClickFlow và mở PowerShell 7 tại thư mục chứa `run.py`. Mã nguồn dự án được quản lý tại [GitHub ClickFlow](https://github.com/CuongNguyen-0712/ClickFlow). Bản mã đi kèm PDF nằm trong tệp ZIP. Xem yêu cầu môi trường ở mục 5.1.

### H.1. Kiểm tra trên tập mẫu

Tệp `data/sample/events_sample_100k.csv` đã có sẵn. Trên máy mới, cài Docker Compose v2 và Python 3.11 trở lên. Sau khi tạo tệp cấu hình, đặt thông tin truy cập trong `.env` trước khi khởi động dịch vụ.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
python -m pip install -r requirements.txt
python run.py up-storage
python run.py init-lake
python run.py stream-sample
$env:DAY = "2019-11-01"
python run.py verify-sample
```

Kiểm tra bảng `bronze/sample_events/` có 100.000 dòng và 15 cột, phân vùng theo ngày. Xem trường `match` trong báo cáo. Nhánh mẫu tạo ID từ nội dung bản ghi, đặt partition và offset bằng −1 và để trống thời điểm phát. Vì vậy nó kiểm tra bước đọc, ghi và truy vấn Delta. Muốn kiểm tra Kafka và độ trễ, dùng quy trình ở mục 5.5.

### H.2. Đối chiếu số liệu đã lưu

Trong thư mục `benchmarks/results/`, mở `demo-week-20261211/reconcile.csv` để kiểm tra bảy ngày dữ liệu sạch. Với dữ liệu có lỗi, so sánh `e6-20261212/e6.csv` và `e6-20261212/accounting.csv`. Hai cột data_match và strict_match phân biệt phép đối soát đầu ra với kiểm tra bổ sung theo bộ đếm Spark.

```powershell
python -m benchmarks.e6_audit benchmarks/results/e6-20261212
python -m benchmarks.collect_runs
python -m benchmarks.ingestion_runs --runs benchmarks/results/consolidated/ingestion_runs.csv summarize
```

Kết quả mong đợi của kiểm tra E6 là 7/7 ngày khớp dữ liệu và 4/7 ngày khớp đồng thời bộ đếm. Bảng tổng hợp có 155 lượt đo. Hai cảnh báo về E4a và E4b phản ánh mỗi kịch bản phục hồi có một lượt đủ bằng chứng.

### H.3. Tệp minh chứng

Video `report/ClickFlow_demo.mp4` dài 5 phút 27 giây. Đoạn Kafka UI bắt đầu ở 02:24, phần phục hồi Spark ở 03:33. Các bảng dữ liệu đính kèm PDF có thể mở từ mục Attachments của trình đọc PDF hoặc từ thư mục kết quả trong ZIP.
