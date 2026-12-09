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

## Topic mới và metadata của Producer

AdminClient thấy topic sẵn sàng không bảo đảm Producer mới đã có metadata tương ứng.
Native benchmark kiểm tra cache của chính Producer cho topic clickflow.bench.*, gồm leader
và số partition khi runner truyền expected_partitions. Warmup/refresh vẫn nằm trong đồng hồ
producer và deadline; E2 chỉ bắt đầu đồng hồ ghi Delta sau khi publish và Kafka audit hoàn tất.

Chỉ synchronous KafkaError._UNKNOWN_TOPIC không fatal/abortable, phát sinh trực tiếp từ
produce() và chưa enqueue, mới được refresh rồi thử lại đúng payload/key/callback trong
queue deadline ban đầu. Lỗi auth, mã produce khác, fatal/abortable và delivery callback
vẫn làm run thất bại; không phát lại thông điệp đã enqueue. Kết quả native ghi số metadata
queries và số lần thử lại enqueue để không che dấu tình trạng cluster.

Tham chiếu pinned SDK: [librdkafka2.6 topic propagation](https://github.com/confluentinc/librdkafka/blob/v2.6.0/INTRODUCTION.md#topic-metadata-propagation-for-newly-created-topics)
và [Python2.6 Producer enqueue failure](https://github.com/confluentinc/confluent-kafka-python/blob/v2.6.0/src/confluent_kafka/src/Producer.c#L278-L309).

Trước khi tạo Producer cho topic mới, create_topic còn gọi module dùng chung
src/ingestion/topic_readiness.py: mỗi broker được liên hệ riêng và chỉ ghi nhận khi
orig_broker_id đúng broker dự kiến; topic đủ partition, leader và ISR được thấy hai lần.
Điều này tránh coi cache của một broker là bằng chứng cả cụm đã áp dụng metadata.
Nếu delivery callback vẫn lỗi thì phép đo vẫn thất bại; không phát lại bản ghi đã enqueue.
