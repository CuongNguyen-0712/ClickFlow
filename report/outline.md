# Báo cáo ClickFlow — dàn ý (theo mục 6.1 của đề, ~30 trang)

Mỗi chương một file `report/chNN_*.md`, hình vào `report/figures/`, số liệu lấy từ `benchmarks/results/`. Bản PDF có mục lục và dấu trang được dựng bằng [build_pdf.py](build_pdf.py).

| Chương | Nội dung | Người viết | Nguồn số liệu | Jira | File |
|---|---|---|---|---|---|
| 1. Giới thiệu | Bài toán, 4 câu hỏi kỹ thuật, phạm vi Sources → Ingestion → Storage, vì sao cần Big Data (Volume/Velocity/Veracity/phân tán) | TV4 Nguyễn Quốc Cường | README, EDA | BIG-55 | `ch01_introduction.md` |
| 2. Cơ sở lý thuyết | Kafka (KRaft, partition, RF, ISR, idempotence); Data Lake, Delta Lake (ACID, time travel, OPTIMIZE/ZORDER); Spark Structured Streaming (checkpoint, watermark) | TV2 Nguyễn Tiến An (Kafka), TV3 Trần Nguyễn Thanh Trúc (Delta/Spark) | — | BIG-53, BIG-54 | `ch02_kafka.md`, `ch02_data_lake_delta.md` |
| 3. Dữ liệu và yêu cầu | Nguồn Kaggle, schema C1, kết quả EDA 2019-Nov, nghiệm thu 01–07/11 và EDA cả tháng, cách tạo Velocity/Veracity | TV1 Trần Đỗ Dáng Thơ | `benchmarks/results/eda-2019-Nov.json` | BIG-52 | `ch03_data.md` |
| 4. Thiết kế | Kiến trúc, data contract C1–C5, thiết kế topic/producer (ingestion), vùng lake/phân vùng/luật kiểm tra (storage), cấu trúc repo | TV2 (ingestion), TV3 (storage) | README, `contracts/` | BIG-53, BIG-54 | `ch04_ingestion.md`, `ch04_storage.md` |
| 5. Cài đặt | Docker Compose, phiên bản ghim, Makefile, cách chạy, giám sát | TV4 | `docker-compose.yml`, README | BIG-55 | `ch05_setup.md` |
| 6. Thực nghiệm | E1–E6: biến, cách đo, bảng/biểu đồ, ≥ 3 lần/cấu hình | TV4 tổng hợp; mỗi người viết E của mình | `benchmarks/results/` | BIG-55 | `ch06_experiments.md` (tổng hợp), `ch06_ingestion_experiments.md` |
| 7. Demo | Kịch bản 5–7 phút, ảnh Grafana/Kafka UI/MinIO, kết quả `make verify` | TV4, TV1 (video) | — | BIG-55, BIG-57 | `ch07_demo.md` |
| 8. Thảo luận | Trả lời 4 câu hỏi bằng số liệu; đánh đổi độ trễ – file nhỏ, acks – throughput; hạn chế 1 máy | cả nhóm | ch. 6 | BIG-56 | `ch08_discussion.md` |
| 9. Kết luận | Kết quả đạt được, hướng mở rộng (Oct 2019, cloud) | cả nhóm | — | BIG-56 | `ch09_conclusion.md` |
| Phụ lục | Cấu hình Kafka (TV2), schema C1–C5 (TV3), `contribution.md`, `ai_usage.md` | TV2, TV3, TV4 | `configs/`, `contracts/`, `docs/` | BIG-58, BIG-59 | `appendix_kafka_contracts.md`, `docs/contribution.md`, `docs/ai_usage.md` |

Quy ước:

Phần TV3 đã có bản viết: [chương2](ch02_data_lake_delta.md),
[chương4 Storage](ch04_storage.md), [nguồn tham khảo](references_storage.md)
và [hướng dẫn ghép](README.md). Các mục này ghép với phần Kafka/kiến trúc của TV2.

- **Tên file chương:** `report/chNN_<chủ_đề>.md` (NN hai chữ số). Một chương có nhiều người viết thì tách file theo phần (vd. `ch04_ingestion.md`, `ch04_storage.md`); khi ghép giữ thứ tự trong bảng trên.
- **Đầu mỗi file:** một dòng trích dẫn `> Người viết · Jira · Nguồn số liệu`.
- **Hình:** `report/figures/chNN_<tên>.png` (PNG ≥ 1600 px chiều ngang; kèm file nguồn `.svg`/`.mmd`/script nếu vẽ bằng code). Trong bài: `![Hình N.M. Mô tả](figures/chNN_<tên>.png)`, dòng dưới ghi *Nguồn: `benchmarks/results/<run>/<file>`*.
- **Bảng:** đánh số `Bảng N.M`, tiêu đề phía trên, nguồn phía dưới. Số thập phân dùng dấu phẩy, phân cách nghìn bằng dấu chấm (1.445.360; 42.206,31).
- **Số liệu:** mọi con số phải có file gốc trong `benchmarks/results/` (hoặc output notebook) và ghi rõ run id. Thí nghiệm lặp ≥ 3 lần/cấu hình; bảng tổng hợp lấy từ `benchmarks/results/consolidated/ingestion_runs_summary.csv`, ghi kèm `n`. Không ước lượng; chưa có số thì ghi *chờ số liệu* và link Jira.
- **Thuật ngữ thống nhất:** sự kiện (event), bronze, quarantine, partition, broker, consumer lag, micro-batch, checkpoint; tên contract C1–C5; giữ nguyên tên kỹ thuật tiếng Anh trong `code`.
- **Lịch:** viết song song với thực nghiệm từ tuần 5; tuần 6 chỉ ghép, review chéo, xuất PDF.

Trạng thái duyệt: **chờ cả nhóm duyệt** dàn ý, phân công và câu hỏi Q1–Q4 (ch.1 mục 1.2, đề xuất của TV4) trên PR BIG-65.
