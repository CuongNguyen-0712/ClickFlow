# Thực nghiệm ingestion — dữ liệu đo của TV2

Phần số liệu cho [BIG-53](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-53). Các bảng dưới đây chỉ dùng output đã chạy; log và JSON gốc nằm trong PR thực nghiệm tương ứng. Không suy rộng mẫu hữu hạn thành toàn bộ tháng dữ liệu.

## Môi trường và đầu vào

Cụm kiểm thử riêng `clickflow-tv2-20261208`: Kafka 3.8.1, Docker Engine 29.9.3, 12 CPU được cấp cho Docker và 8.182.251.520 byte bộ nhớ. Ba broker/controller chạy trên cùng một host. Đây là thí nghiệm tại một máy, không phải đo trên ba máy vật lý hoặc xác nhận cấu hình đã chạy trên máy của cả bốn thành viên.

Mẫu E1 có 100.000 dòng ngày 01/11/2019, file `events_sample_100k.csv`, SHA-256 `69c353e85ddf091515a223cac0f172653700b7e2dce28c97b7cd8407fccdff8c`. ID hash của toàn cohort là `052d7a18db95fbf05cd3e5426874f053b0bf7da3fc27056062e277d3b0fc8264`. Tên source và cách định danh của runner benchmark được giữ trong manifest; không coi đây là vị trí dòng gốc của toàn bộ 2019-Nov.csv.

## Baseline công cụ Kafka

Nguồn: [BIG-24, PR17](https://github.com/CuongNguyen-0712/ClickFlow/pull/17), `benchmarks/results/kafka-baseline-20261208/summary.json` và ba file run log. Mỗi lần gửi 1.000.000 bản tin tổng hợp 400 byte, 6 partition, RF3, minimum ISR2, `acks=all`, idempotence, LZ4, linger20ms, batch262144byte.

| Lần | Bản tin/giây | MB/s do tool báo | Latency trung bình (ms) | p95 (ms) |
|---|---:|---:|---:|---:|
| 1 | 159.464,20 | 60,83 | 150,47 | 286 |
| 2 | 193.498,45 | 73,81 | 20,55 | 58 |
| 3 | 181.192,24 | 69,12 | 25,26 | 71 |

Giữ cả lần đầu có tác động cold start. Trung vị thông lượng là 181.192,24 bản tin/giây; không lấy trung bình các p95 để tạo một p95 tổng hợp. MB/s của tool là tốc độ payload do công cụ tính, không phải số byte nén đo tại card mạng.

## E1 — producer ứng dụng

Nguồn: [BIG-27, PR19](https://github.com/CuongNguyen-0712/ClickFlow/pull/19), `benchmarks/results/e1-39664f6c4c03428a9308be6a8338b612/`. Runner dùng `--engine application`, tức EventProducer của BIG-26. Mỗi cấu hình gửi 100.000 sự kiện thực từ mẫu; cả sáu phép đối soát Kafka đều không có missing, duplicate hoặc unexpected ID.

| Nén | acks | Idempotence | Thời gian (s) | Sự kiện/giây |
|---|---|---|---:|---:|
| none | 1 | Tắt | 3,138 | 31.872,43 |
| none | all | Bật | 2,950 | 33.902,29 |
| lz4 | 1 | Tắt | 2,204 | 45.369,86 |
| lz4 | all | Bật | 2,369 | 42.206,31 |
| zstd | 1 | Tắt | 2,826 | 35.379,81 |
| zstd | all | Bật | 2,330 | 42.914,72 |

Đây là một lượt đo sơ bộ mỗi cấu hình; thứ tự chạy và khởi động có thể ảnh hưởng kết quả. Zstd/all cao nhất trong nhóm durable ở lượt này, nhưng chênh lệch với lz4/all khoảng 1,7% chưa có lặp để kết luận ổn định. Giữ mặc định LZ4, acks=all, idempotence và các tham số gom lô hiện có; bản đầy đủ E1 của TV1 cần lặp lại trước khi tối ưu thêm. Acks1 là phép so sánh với bảo đảm khác, không phải phương án mặc định được chốt.

Baseline dùng payload tổng hợp, còn E1 serialize JSON C3 qua ứng dụng. Hai loại payload, client và cửa sổ đo khác nhau; không trừ hai thông lượng để quy kết một tỷ lệ overhead thuần cho Python hoặc HTTP.

## S3 Sink — kiểm tra giao diện raw

Nguồn: [BIG-29, PR25](https://github.com/CuongNguyen-0712/ClickFlow/pull/25), `benchmarks/results/s3-sink-smoke-20261208.json`. 300 fixture C3 được Kafka xác nhận; tổng chênh offset là 300. Đọc lại sáu object gzipJSON cho 300 dòng, 300 ID duy nhất, 0 dòng trùng. Connector cùng hai task ở trạng thái RUNNING; đăng ký cấu hình hai lần vẫn thành công.

Đường object là `lake/raw/ecom.events.raw/dt=2026-12-08/hour=09/`, giờ UTC theo cấu hình sink. Đây là smoke bằng fixture sinh ra, không phải kết quả EDA hoặc phép đo throughput trên Kaggle.
