# Chương 2 — Cơ sở Kafka và tầng tiếp nhận sự kiện

Phần TV2, [BIG-53](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-53). Phiên bản triển khai của ClickFlow là Apache Kafka 3.8.1; cấu hình thực tế nằm trong `docker-compose.yml`, `configs/kafka_topics.yaml` và `configs/pipeline.yaml`.

## 2.1. Topic, partition và offset

ClickFlow nhận các hành vi `view`, `cart`, `purchase` từ tập dữ liệu thương mại điện tử. Topic `ecom.events.raw` là điểm giao giữa Sources, Ingestion và Storage. Một topic chia thành nhiều partition; mỗi partition có chuỗi offset riêng. Offset nhận diện vị trí bản tin trong partition, còn `event_id` nhận diện sự kiện nghiệp vụ khi phát lại. Hai bản tin có cùng `event_id` vẫn có thể mang hai offset khác nhau.

Số partition mặc định là 6. Khóa bản tin là chuỗi UTF-8 của `user_id`. Việc giữ thứ tự chỉ có ý nghĩa trong một partition; không suy ra thứ tự toàn topic. Khi thay đổi số partition, ánh xạ khóa có thể đổi. Vì vậy E2 dùng topic riêng cho từng cấu hình, không đổi topic đang phục vụ pipeline. Cơ chế log và giới hạn thứ tự này được trình bày trong [thiết kế Kafka 3.8](https://kafka.apache.org/38/design/design/).

## 2.2. KRaft và nhóm biểu quyết

Ba dịch vụ `kafka-1`, `kafka-2`, `kafka-3` cùng giữ vai trò `broker,controller`. Các controller trao đổi tại cổng nội bộ 9093 và dùng danh sách voter có node ID 1, 2, 3. Với ba controller, đa số là hai; mất một node vẫn có thể duy trì nhóm biểu quyết. Đây là lựa chọn gọn cho thực nghiệm trên một máy. Ba container cùng máy không tạo ra ba miền lỗi vật lý độc lập. [Tài liệu KRaft 3.8](https://kafka.apache.org/38/operations/kraft/) giải thích vai trò controller, quorum và giới hạn của chế độ kết hợp.

Listener nội bộ `kafka-N:9092` phục vụ Collector, Connect và Spark. Listener công bố cho host là `localhost:29092`, `localhost:29093`, `localhost:29094`. Bootstrap chỉ mở đầu việc tìm cụm; client còn phải truy cập được địa chỉ broker được công bố. Kiểm thử từ host và từ mạng Docker do đó là hai phép kiểm tra khác nhau.

## 2.3. Replication và ISR

Mỗi partition có ba bản sao (`replication_factor=3`). `min.insync.replicas=2` kết hợp `acks=all` yêu cầu tập bản sao đồng bộ đáp ứng mức tối thiểu trước khi chấp nhận ghi. Điều này khác với việc chờ mọi broker đã từng được gán bản sao: ISR có thể thay đổi khi một broker chậm hoặc ngừng chạy. Nếu không đủ ISR, ghi phải báo lỗi thay vì được coi là thành công. [Cấu hình topic Kafka 3.8](https://kafka.apache.org/38/configuration/topic-level-configs/) là nguồn tham chiếu cho các tham số này.

E4a kiểm tra mất một broker trong lúc có tải, sau đó phục hồi và đối soát ID. Chỉ thấy container khởi động lại hoặc số dòng bằng nhau chưa đủ chứng minh không mất/trùng: có thể đồng thời thiếu một ID và thừa một ID khác. Bằng chứng cần giữ tập ID đã được xác nhận, tập ID quan sát, bản sao trùng và các ID ngoài dự kiến.

## 2.4. Idempotence, gom lô và nén

Producer mặc định bật idempotence và `acks=all`, dùng `lz4`, `linger.ms=20`, `batch.size=262144`. Gom lô giúp giảm số yêu cầu; nén giảm lượng byte truyền và lưu. Chi phí chờ gom lô và chi phí CPU là một phần của phép đánh đổi giữa thông lượng và độ trễ. [Cấu hình producer Kafka 3.8](https://kafka.apache.org/38/generated/producer_config.html) mô tả quan hệ giữa batching, compression, acknowledgement và idempotence.

Idempotence bảo vệ việc thư viện gửi lại bản tin trong phiên producer; không thay thế khóa nghiệp vụ và không tự khử trùng một lần phát lại mới của ứng dụng. Khi client không biết kết quả gửi và thử lại, Storage vẫn cần giữ `event_id` ổn định và áp dụng hợp đồng C4. Không suy ra bảo đảm đúng một lần cho toàn bộ CSV → Kafka → Delta chỉ từ một cờ producer.

## 2.5. Kafka Connect và hai đường nạp

Đường nạp trực tiếp dùng `confluent-kafka` cho phát lại dữ liệu lịch sử. Đường HTTP dùng Collector API để kiểm tra toàn bộ lô trước khi gửi. Hai đường đều tạo JSON UTF-8 theo C3 và gắn khóa `user_id`. C2 quy định trạng thái HTTP; C3 quy định hình dạng bản tin.

Kafka Connect là consumer độc lập ghi bản lưu raw xuống MinIO, song song với nhánh Spark ghi Delta bronze/quarantine. Trạng thái connector và trạng thái từng task đều phải được kiểm tra: chỉ thấy REST API trả thành công chưa chứng minh task đang chạy hay đã có object. Xem [Kafka Connect User Guide 3.8](https://kafka.apache.org/38/kafka-connect/user-guide/).

Raw JSON phục vụ kiểm tra và phát lại; bronze phục vụ dữ liệu đã qua quy tắc chất lượng. Các đường `raw/csv/`, `raw/ecom.events.raw/`, `bronze/events/` và `quarantine/events/` có mục đích riêng. Phụ lục C1–C5 giữ rõ trường nào được bảo toàn, trường nào được bổ sung và trường nào không đi tiếp sang bronze.
