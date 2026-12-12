# Chương 9. Kết luận


## 9.1. Kết quả đạt được

- Pipeline **Sources → Ingestion → Storage** chạy hoàn toàn bằng Docker Compose trên một máy: simulator phát lại dữ liệu Kaggle theo `event_time`; Kafka KRaft 3 broker (RF 3, minISR 2) nhận qua producer hoặc Collector API; Spark Structured Streaming ghi Delta Lake trên MinIO với vùng bronze/quarantine và luật chất lượng 1–5.
- **Đúng dữ liệu có kiểm chứng:** nạp mức Demo 01–07/11/2019, 11.570.698 sự kiện, `make verify` khớp 7/7 ngày. Lỗi broker (E4a) và kill driver Spark (E4b) đều không làm mất hay nhân đôi bản ghi.
- **Luật chất lượng kiểm chứng theo `event_id` (E6):** 11.654 bản hỏng và 11.543 bản trùng chèn có seed vào 7 ngày Demo đều được tách đúng (quarantine đúng luật, trùng còn một bản). Bộ đếm drop của Spark đếm lặp khi chạy lại task, nên việc đối soát cần dựa trên số đếm bảng thay vì metric.
- **Số liệu cho từng quyết định thiết kế:** acks=all + idempotence + lz4 (E1), trigger 10 s + OPTIMIZE hằng ngày (E3, E5), partition theo `event_date` cho pruning (E5). Mỗi số đều có file gốc trong `benchmarks/results/` và lặp ≥ 3 lần ở các thí nghiệm chính.
- **Vận hành:** dashboard Grafana "Ingestion health" tự provision, `make verify` đối soát theo ngày với manifest drop count đo được, runbook xử lý lỗi thường gặp.

## 9.2. Điều kiện bàn giao cho Processing

Nhóm nhận có thể bắt đầu bằng truy vấn tổng hợp theo loại hành động ở mục 4.7.6. Với mỗi ngày, cần lưu phiên bản Bronze và kết quả đối soát tương ứng. Khi cần điều tra sai lệch, nhóm vận hành truy ngược theo event_id hoặc cặp partition và offset. Với bản ghi hỏng không xác định được thời điểm sự kiện, ngày tiếp nhận chỉ dùng để tìm tệp Quarantine.

## 9.3. Hướng mở rộng

- **Đối soát không phụ thuộc metric:** thay `duplicates_dropped` trong phương trình `verify` bằng số offset Kafka trừ bronze và quarantine; sửa `process_batch` để mỗi batch chỉ được tính một lần (lỗi counter âm ở E6).
- **Mức Full và thêm tháng:** nạp cả tháng 11/2019 (67.501.979 sự kiện) rồi thêm `2019-Oct.csv` (~42 triệu). Cần máy RAM lớn hơn, hoặc giữ `max_offsets_per_trigger` ≤ 100.000 và nạp theo tuần.
- **Mức ~285 triệu sự kiện (Oct 2019 – Apr 2020):** cần cụm nhiều máy. Kafka và Spark tách node để kiểm chứng lại E2 trong điều kiện mở rộng thật.
- **Triển khai cloud:** thay MinIO bằng S3/ADLS, Spark bằng dịch vụ quản lý (EMR/Databricks), Kafka bằng MSK/Confluent Cloud. Contract C1–C5 và luật chất lượng giữ nguyên.
- **Tầng tiếp theo:** silver/gold cho phân tích hành vi (phễu view → cart → purchase), nằm ngoài phạm vi đồ án này.
