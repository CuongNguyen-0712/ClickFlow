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

## E2 — partition và worker Spark

Nguồn: [BIG-31, PR24](https://github.com/CuongNguyen-0712/ClickFlow/pull/24), `benchmarks/results/e2-d388f52197a44fce85c75bba01f92448/`. Mã runner được giữ nguyên ở `c1be4ca`, shared benchmark ở `4fcb0b3`. Ma trận 1/3/6/12 partition × 1/2 worker × 3 lần lặp đã hoàn tất: **24/24 đạt**, mỗi phép đo 100.000 dòng cùng mẫu và hash cohort như E1.

Mọi ca đều có 100.000 ACK, đọc lại 100.000 ID tại Kafka và Delta, không missing/duplicate/unexpected, lag offset cuối 0. Root đã tính lại độc lập thông lượng và độ lệch chuẩn mẫu từ từng result.json, đồng thời đối chiếu endOffset Spark với snapshot Kafka. Trước khi phát, mỗi broker đã trả lời metadata đúng origin, đủ partition/leader/ISR trong hai lượt kiểm tra.

| Partition | 1 worker: trung bình ± SD (dòng/s) | 2 worker: trung bình ± SD (dòng/s) |
|---:|---:|---:|
| 1 | 4.576,15 ± 698,96 | 3.565,71 ± 406,79 |
| 3 | 4.569,68 ± 160,64 | 4.337,63 ± 184,84 |
| 6 | 3.750,01 ± 341,16 | 3.647,16 ± 180,48 |
| 12 | 3.782,79 ± 105,91 | 3.656,34 ± 119,26 |

![E2: thông lượng query hữu hạn, trung bình và độ lệch chuẩn mẫu](figures/e2-bronze-throughput.png)

SD là độ lệch chuẩn mẫu của ba lần lặp, không phải khoảng tin cậy. Đồng hồ đo bắt đầu trước `writeStream.start` và kết thúc khi progress xác nhận đủ cohort; gồm khởi động query và commit Delta, không gồm khởi động JVM/session hay tạo bảng ban đầu. Cohort đã được nạp vào Kafka trước query; cột dòng/s là thông lượng query Delta hữu hạn, không phải throughput producer hoặc consumer-group lag.

Mẫu này chưa cho thấy lợi ích ổn định khi tăng từ một lên hai worker. Hai nhóm worker được chạy theo thứ tự, các mức partition cũng theo thứ tự tăng dần; startup, overhead và dao động trên một host chưa được tách riêng. Không suy ra quy luật mở rộng tuyến tính hoặc lựa chọn tối ưu cho toàn tháng; giữ mặc định topic chung 6 partition. Probe chỉ xử lý C3 hợp lệ vào bảng benchmark C4 riêng, chưa kiểm chứng production quality/quarantine/dedup.

`summary.json`, `summary.csv`, `trials.csv` và PNG/SVG là đầu ra trực tiếp. `full-evidence.tar.xz` giữ nguyên byte của 120 manifest/log/result; `raw-evidence-index.json` ghi SHA-256 và xác nhận giải nén đọc lại đủ file. Hai lượt thử thất bại trước đó được giữ ở thư mục failed/interrupted riêng, không đưa vào bảng. Ảnh trong `ui/` gắn đúng run/case và xác nhận một/hai worker cùng query RUNNING; ảnh query lúc startup có rate NaN chỉ dùng làm bằng chứng trạng thái. Chưa có ảnh Grafana của phép đo này; phần dashboard/metric do TV4 phụ trách vẫn cần phối hợp.

## E4a — dừng một broker dưới tải

Nguồn: [BIG-30, PR23](https://github.com/CuongNguyen-0712/ClickFlow/pull/23), `benchmarks/results/e4a-94ec1edd1439492d85d4c1e54111461b/result-summary.json` cùng gói full-evidence.json.gz chứa log, snapshot ISR và manifest. Mẫu gồm 30.000 dòng, tốc độ phát đặt 200 sự kiện/giây, 6 partition, RF3/minimum ISR2, acks=all, LZ4, idempotence. Connect tạm dừng trong phép đo; Kafka UI vẫn chạy để ghi hình.

| Đại lượng | Kết quả |
|---|---:|
| Broker dừng | kafka-2 |
| Dừng được ghi nhận (UTC) | 09:21:48,682 |
| Lệnh Docker start đã trả về (UTC) | 09:23:49,469 |
| Từ Docker stop hoàn tất đến Docker start trả về | 120,781 giây |
| Sự kiện mới được gửi và ACK trong cửa sổ dừng | 24.383 |
| Đã ACK / Kafka đọc lại / Delta đọc lại | 30.000 / 30.000 / 30.000 |
| Missing / duplicate / unexpected ID | 0 / 0 / 0 ở cả Kafka và Delta |
| Lag offset cuối | 0 |
| Quan sát ISR đủ ba replica sau restart | 13,0 giây |

![E4a: ISR tối thiểu quan sát được sau khi Docker start trả về](figures/e4a-isr-recovery.png)

Biểu đồ dùng 14 snapshot metadata thật, lấy ISR nhỏ nhất trong sáu partition. Lần đầu quan sát đủ ba replica cách mốc lệnh Docker start trả về khoảng 13 giây; khoảng lấy mẫu xấp xỉ một giây. Trường log lịch sử có tên `restart_requested` nhưng được runner ghi sau khi lệnh start đã trả về, vì vậy đây là mốc gốc trên trục thời gian. Đường nối chỉ hỗ trợ đọc các điểm quan sát, không chứng minh thời điểm chuyển ISR chính xác giữa hai lần poll. JSON nguồn và SHA-256 nằm ở `figures/e4a-isr-recovery.source.json`; script `report/render_ingestion_figures.py` tái tạo PNG/SVG từ result-summary.json của PR23, với Matplotlib trong `benchmarks/e2-requirements.txt` của PR24.

Khoảng 120,781 giây là cửa sổ lệnh Docker được runner ghi nhận; thời điểm tiến trình Kafka thực sự ngừng/sẵn sàng có thể khác. Không dùng giá trị này làm thời lượng mất khả dụng chính xác của broker.

Hash multiset ID kỳ vọng, Kafka và Delta cùng là `361c51619ca6ea08afae7cf6a39bea6abefa8dc00f5499beaa317ba3ba3a476a`. Việc đếm ACK trong outage yêu cầu cả thời điểm submit và callback đều thuộc pha broker đã dừng; không lấy ACK trễ của dữ liệu gửi trước đó làm bằng chứng chịu tải mới.

Query Delta hữu hạn mất 157,768 giây, gồm thời gian nạp có rate limit và khởi động streaming. Vì vậy 190,15 dòng/giây ở phép này phản ánh kịch bản chịu lỗi có giới hạn tốc độ, không phải sức chịu tải cực đại. Probe dùng C3 hợp lệ và vùng benchmark riêng; kết quả không kiểm chứng toàn bộ luật chất lượng/replay của pipeline Storage.

Video Kafka UI đi kèm PR23 dài 51,2 giây, phát nhanh 4x, ghi 41 ảnh thật trong cửa sổ 09:21:31,917–09:24:51,896 UTC. Mỗi frame có timestamp và chỉ mục nguồn; diễn biến hiển thị 3→2→3 broker. Không dùng nhãn UI thay cho đối soát ID và offset ở bảng trên.
