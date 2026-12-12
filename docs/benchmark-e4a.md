# E4a — tắt một broker khi đang nạp

Phụ thuộc shared benchmark foundation của BIG-27. Chạy trên Compose project thử nghiệm riêng:

```powershell
python -m benchmarks.e4a_broker --compose-file C:/path/ClickFlow/docker-compose.yml --env-file C:/path/ClickFlow/.env.example --project clickflow-test
```

Lệnh mặc định phát 30.000 bản ghi sạch từ mẫu ngày 01/11/2019 với giới hạn 200 dòng/s.
Sau 1.000 lần enqueue, runner dừng **chỉ kafka-2** trong 120 giây rồi khởi động lại.
Topic riêng có 6 partition, RF3, min ISR2, producer idempotent acks=all/lz4.
Cả ba broker phải đang chạy trước phép thử. Không dùng project đang phục vụ người khác:
phép thử thực sự dừng broker đã chọn; cleanup luôn thử khởi động lại khi lỗi/interrupt; nếu khôi phục lỗi thì kết quả là failed.

Runner chờ query Spark hoạt động trước khi gửi. Spark probe chỉ xử lý cohort C3 sạch,
ghi Delta ở lake/benchmarks/ingestion/<id>/bronze và checkpoint riêng, không dùng bảng
bronze/events hay pipeline quality/quarantine/dedup production. File mẫu là provenance
thật của các ID benchmark; không suy luận về toàn bộ 2019-Nov hay các bản ghi lỗi.

Kết quả cần đủ bằng chứng: event_id mới được gửi và ACK ngay trong lúc broker dừng,
toàn bộ ACK thành công, Kafka snapshot và Delta read-back cùng khớp chính xác multiset ID,
lag offset cuối bằng 0, ISR trở về 3. Chỉ bằng số lượng bằng nhau sẽ không được tính đạt.
Thời gian phục hồi đo từ khi Docker start trả về tới lần metadata đầu tiên quan sát ISR=3;
độ phân giải poll là khoảng một giây, gồm overhead truy vấn metadata.

benchmarks/results/e4a-<id>/ chứa result.json, log broker giới hạn 200 dòng cuối,
manifest cohort và driver log/bronze.json. Hãy giữ kết quả failed khi điều tra;
không biến failure thành bằng chứng không mất/trùng. Runner không xóa topic hoặc dữ liệu.

e4_failover.sh được giữ nguyên để không đè phần E4b đang có PR của TV3.
Điểm vào E4a mới là e4a_broker.sh; `python run.py bench` vẫn phát hiện script e*.sh,
nhưng cần chạy E4a riêng với --compose-file và --project rõ ràng.

Bằng chứng thực tế ngày 08/12/2026: xem benchmarks/results/e4a-94ec1edd1439492d85d4c1e54111461b/README.md, gồm video Kafka UI 4x, UTC frame index và bộ đối soát Kafka/Delta.

Trường lịch sử actual_outage_seconds đo cửa sổ từ Docker stop trả về đến Docker start trả về.
Nó không phải phép đo chính xác thời gian tiến trình broker không khả dụng.
Nhãn restart_requested trong fault_events được giữ nguyên; timestamp này được ghi sau Docker start trả về.
