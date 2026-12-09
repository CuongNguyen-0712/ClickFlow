# E2 — partition × worker, ghi Delta thật

Phụ thuộc shared benchmark foundation BIG-27. Cài requirements.txt và
`python -m pip install -r benchmarks/e2-requirements.txt` nếu chưa có Matplotlib.

```powershell
python -m benchmarks.e2_partitions --compose-file C:/path/ClickFlow/docker-compose.yml --env-file C:/path/ClickFlow/.env.example --project clickflow-test
```

Dùng Compose project thử nghiệm riêng, Spark master tại --spark-ui-url (mặc định localhost:8090/json/),
ba broker và cả hai worker đã được tạo. Runner chỉ start/stop spark-worker-2;
không recreate container và không thay đổi dữ liệu/config topic production.
Trước mỗi nhóm, nó chờ master thấy đúng 1 hoặc 2 worker; cleanup đưa worker-2 về trạng thái ban đầu.

Ma trận đầy đủ 1/3/6/12 partition × 1/2 worker × ít nhất 3 lần = 24 phép đo.
Mỗi ô tạo topic RF3/min ISR2 mới và dùng topic/checkpoint/bảng Delta riêng.
Mẫu 100.000 dòng ngày 01/11/2019 được hash và ghi rõ là finite_sample.
--records N cho phép mẫu nhỏ hơn; bảng/biểu đồ phải công bố N, không gọi đó là toàn bộ ngày.

Luồng thực tế của phép đo: nạp C3 sạch → snapshot Kafka → Spark Structured Streaming →
Delta theo C4 ở lake/benchmarks/ingestion/<case-id>/bronze → đọc lại và đối soát ID chính xác.
Producer dùng cùng một cấu hình acks=all/lz4/idempotence/murmur2 cho mọi ô.
Đồng hồ query gồm stream startup và ghi đủ cohort, nên số đo là thông lượng của query hữu hạn;
không suy luận tuyến tính hoặc gọi là thông lượng steady-state của hệ thống.

Đây là benchmark-only valid-C3 probe, không thay thế quality/quarantine/dedup production
đang được TV3 phát triển. Nó không chứng minh xử lý bản ghi hỏng hay replay production.

Lag là chênh lệch giữa end-offset snapshot của Kafka và endOffset đã commit của Spark query.
Spark không commit consumer group offsets theo cách một consumer thông thường làm; vì vậy
runner không gắn nhãn consumer-group lag cho số này. Mỗi phép đo phải có lag cuối 0,
multiset ID Kafka/Delta khớp đủ và không trùng; thiếu partition trong progress là lỗi.
initial_offset_backlog là số offset chờ trước khi query bắt đầu, không phải một metric peak tùy ý.

Kết quả từng phép đo nằm trong benchmarks/results/e2-<id>/pN-wN-rN/result.json;
summary.csv/json, trials.csv và bronze-throughput.png/svg chỉ hoàn tất khi đủ mọi ô.
Biểu đồ hiển thị trung bình ± độ lệch chuẩn mẫu qua tối thiểu 3 lần chạy.
Giữ driver log, source hash, worker snapshots và các kết quả failed để giải thích phép đo.

## Verified full run

The complete 24-trial finite-sample run is [e2-d388f52197a44fce85c75bba01f92448](../benchmarks/results/e2-d388f52197a44fce85c75bba01f92448/README.md). All trials passed exact Kafka/Delta ID and final-offset audits. Its CSV/JSON, mean ± sample SD plots, original compressed evidence with SHA-256 index, and genuine one/two-worker Spark UI captures are committed together. Grafana evidence and production quality/replay validation remain outside this valid-C3 probe.
