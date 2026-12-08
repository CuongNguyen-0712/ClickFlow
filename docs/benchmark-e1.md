# E1 — producer trên mẫu hữu hạn

Chạy từ thư mục repo: `python -m benchmarks.e1_producer` (hoặc `bash benchmarks/e1_producer.sh`).
Cần cụm Kafka ba broker đang chạy và dependencies trong requirements.txt.
Có thể đổi bootstrap bằng `--bootstrap-servers host:port,...` và số bản ghi bằng `--records N`.

Runner đọc đúng N bản ghi của ngày 2019-11-01 từ data/sample/events_sample_100k.csv,
lưu checksum toàn bộ file và ID xác định theo vị trí bản ghi trong file mẫu.
Đây là mẫu hữu hạn, không phải toàn bộ ngày trong 2019-Nov.csv; ID của file mẫu
không được dùng để khẳng định đối soát toàn bộ dữ liệu tháng.

Ma trận: none/lz4/zstd × acks=1/all. Với acks=1, runner **tắt idempotence**;
cấu hình này chỉ dùng để so sánh thông lượng, không thay thế mặc định bền vững acks=all.
Mỗi ô tạo topic clickflow.bench.e1.* riêng (6 partition, RF3, min ISR2, retention một giờ);
không thay đổi hoặc xóa ecom.events.raw. Hãy giữ dung lượng đĩa đủ cho các topic thử nghiệm.

Đồng hồ bắt đầu trước khi gửi và kết thúc sau flush thành công. Chỉ callback thành công
được tính; pending hoặc delivery error làm runner trả mã 1. records/s và MiB/s gồm serialize,
enqueue và flush; latency là thời gian ứng dụng từ enqueue tới callback, không phải độ trễ
đầu-cuối bronze. Engine được ghi rõ là confluent-kafka-client: đây là phép so sánh client,
không phải số đo đầy đủ của simulator/Collector hoặc wrapper production.

Sau mỗi ô, consumer độc lập đọc tới snapshot offset cuối và so sánh multiset event_id.
Cùng số lượng không đủ: thiếu ID, ID lạ hoặc trùng ID đều làm phép đo thất bại.
Kết quả JSON từng ô, summary.csv và summary.json nằm trong benchmarks/results/e1-<id>/.
Đề xuất compression chỉ chọn trong các ô acks=all và chỉ có giá trị với mẫu/máy đã đo.
Giữ pipeline.yaml mặc định tới khi nhóm xem xét số đo trên workload đại diện.

Nguồn API: [Confluent Python client](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html).

Dùng `--engine application` sau khi BIG-26 đã có trong checkout để đo chính EventProducer.
Chế độ này lấy mean delivery latency từ metric librdkafka của wrapper và không cung cấp p95;
không trộn cột latency giữa hai engine. Mỗi summary chỉ chứa một engine.

Các module spark_ingestion_probe.py và spark_probe_host.py là nền tảng dùng chung cho
E4a/E2: copy runner vào container, đọc cohort C3 sạch và ghi bảng C4 riêng trong
lake/benchmarks/ingestion/<id>/bronze. Chúng đo ghi Delta thực tế và đối soát ID;
không thay thế bộ luật chất lượng/quarantine/khử trùng của pipeline production.
