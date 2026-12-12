# Chương 1. Giới thiệu


## 1.1. Bài toán

Một sàn thương mại điện tử đa ngành sinh liên tục các sự kiện hành vi `view`, `cart`, `purchase` của người dùng trên sản phẩm. Đội phân tích cần dữ liệu này **đầy đủ, không trùng, đúng kiểu và truy vấn được trong vài chục giây** sau khi sự kiện xảy ra. Mỗi tháng có hàng chục triệu dòng, nên một tiến trình đọc file CSV theo lô ban đêm không đáp ứng được.

Theo danh mục ở mục 4 của đề, quy trình trọng tâm được trình bày là **Ingestion → Storage**. Điểm nhận là thông điệp JSON trên topic `ecom.events.raw`. Điểm bàn giao là dữ liệu trên MinIO có schema, phân vùng và truy vấn kiểm chứng. Nhóm xây dựng thêm nguồn mô phỏng và hai đường phát để có thể kiểm thử độc lập từ CSV đến kho dữ liệu.

Ba thành phần tham gia lần chạy xuyên suốt gồm

- **Sources:** dataset Kaggle *eCommerce behavior data from multi category store* (REES46), file `2019-Nov.csv`. Simulator phát lại dữ liệu như luồng thời gian thực theo đúng thứ tự `event_time`, với hệ số tăng tốc `SPEED`.
- **Ingestion:** cụm Kafka KRaft 3 broker (topic `ecom.events.raw`, 6 partition, RF 3, `min.insync.replicas=2`), có hai đường vào: producer trực tiếp và Collector API (HTTP).
- **Storage:** Spark Structured Streaming ghi Delta Lake trên MinIO, gồm vùng `bronze` (dữ liệu hợp lệ, partition `event_date`), `quarantine` (bản ghi vi phạm luật kèm `error_reason`) và `raw` (bản sao JSON gzip từ Kafka Connect để nạp lại).

Phân tích (silver/gold, dashboard nghiệp vụ, ML) nằm ngoài phạm vi. Nhóm Processing có thể đọc Bronze theo C4. Nhóm vận hành dùng Quarantine theo C5 để truy vết bản ghi lỗi.

## 1.2. Bốn câu hỏi kỹ thuật


| # | Câu hỏi | Thí nghiệm |
|---|---|---|
| Q1 | Cấu hình producer nào (nén, `acks`, idempotence, gom lô) cho thông lượng cao nhất mà vẫn giữ bảo đảm không mất dữ liệu? | E1 |
| Q2 | Thông lượng ghi bronze tăng thế nào khi tăng số partition Kafka và số worker Spark trên một máy? | E2 |
| Q3 | Trigger của Structured Streaming đánh đổi độ trễ đến đầu micro-batch với số file nhỏ trên lake thế nào? | E3, E5 |
| Q4 | Khi một broker hoặc job Spark chết giữa chừng, pipeline có mất hay nhân đôi sự kiện không, và luật chất lượng có tách đúng mọi bản ghi hỏng/trùng không? | E4a, E4b, E6 |

## 1.3. Vì sao cần công cụ Big Data

| Đặc trưng | Biểu hiện trong bài toán | Bằng chứng |
|---|---|---|
| **Volume** | `2019-Nov.csv` khoảng 9,0 GB, 67.501.979 dòng một tháng. Riêng ngày 01/11/2019 có **1.445.360** dòng. Kafka log tối đa ~18 GB (6 partition × 1 GB × RF 3). | `README.md` (Dữ liệu nguồn), `docs/runbook.md` (kiểm chứng CSV tháng thật), `configs/kafka_topics.yaml` |
| **Velocity** | Phát lại ×100 (mặc định) đến ×1000 (Demo): một ngày dữ liệu đổ vào trong khoảng 14 phút đến 1,5 phút, cần xử lý liên tục thay vì theo lô. | `configs/pipeline.yaml`, E3 |
| **Veracity** | Dữ liệu thật có `brand`, `category_code` null. Simulator chèn thêm bản ghi hỏng và bản trùng có kiểm soát (`fault_injector`). Pipeline phải tách bản hỏng vào quarantine và loại bản trùng, và chứng minh bằng đối soát theo ngày. | `src/sources/fault_injector.py`, `queries/verify.sql`, E6 |
| **Phân tán / chịu lỗi** | Các container chia sẻ cùng một máy chủ. Kafka RF 3 cùng checkpoint Spark cho phép tắt một broker hoặc kill job mà không mất và không trùng dữ liệu. | E4a, E4b |

Kết quả quét CSV tháng 11 cho thấy 67.501.979 sự kiện. Chương 3 trình bày phân bố theo ngày và giờ UTC.

**Vì sao cần Kafka khi Spark có thể đọc CSV?** Đọc trực tiếp phù hợp để thống kê dữ liệu lịch sử như ở chương 3. Với luồng liên tục, Kafka giữ sự kiện trong thời gian Spark gián đoạn và cho phép hai nhánh lưu raw và ghi Bronze tiến hành độc lập. Chi phí bổ sung là vận hành broker, sao chép và kiểm soát dung lượng log. E4a và E4b kiểm tra lợi ích phục hồi này ở hai điểm lỗi khác nhau.

## 1.4. Đóng góp và cấu trúc báo cáo

- Pipeline chạy hoàn toàn bằng Docker Compose trên một máy (`make up`), các phiên bản được ghim (chương 5).
- Contract C1–C5 cho từng ranh giới dữ liệu (chương 4, phụ lục).
- Sáu thí nghiệm E1–E6 với số lần lặp và tập dữ liệu xác định theo từng phép đo, kết quả gốc trong `benchmarks/results/` (chương 6; đối chiếu tiêu chí tại mục 6.10).
- Đối soát theo ngày bằng `make verify` và dashboard Grafana "Ingestion health" cho demo (chương 7).

Chương 2 trình bày cơ sở lý thuyết, chương 3 dữ liệu, chương 4 thiết kế, chương 5 cài đặt, chương 6–7 thực nghiệm và demo, chương 8–9 thảo luận và kết luận.
