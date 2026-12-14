# Báo cáo ClickFlow

[Bản PDF](ClickFlow_report.pdf) gồm tóm tắt, mục lục, chín chương, phụ lục hợp đồng dữ liệu, tài liệu tham khảo, đóng góp và khai báo AI.

Từ thư mục gốc, chạy `uv run --with markdown --with pymupdf python report/build_pdf.py`. Chương trình dùng Chrome hoặc Edge để in A4 hai lượt, xác định số trang, sau đó tạo dấu trang trong PDF. Xem thứ tự chương tại [build_pdf.py](build_pdf.py). Bản đo riêng của TV2 được lưu tại [ch06_ingestion_experiments.md](ch06_ingestion_experiments.md). Chương 6 tổng hợp dùng ma trận E1 chính thức 39 lượt.

[Video demo 5 phút 27 giây](ClickFlow_demo.mp4) có phụ đề tiếng Việt, sử dụng hình chụp hệ thống, bản ghi E4a và E4b cùng bảng đối soát. Đoạn Kafka UI bắt đầu ở 02:24, đoạn khôi phục Spark ở 03:33. PDF đính kèm bảng thống kê nguồn, bảng đối chiếu E6, danh sách phân vùng MinIO và tổng hợp benchmark.

## Kiểm tra số liệu

Phạm vi chính là 01–07/11/2019 (UTC), 11.570.698 sự kiện. Chạy `python -m benchmarks.check_demo_week` để đối chiếu hai bộ bằng chứng ngày 11 và 14/12. CSV đối soát và manifest của lượt ngày 14/12 được đính kèm PDF. EDA bao phủ toàn tháng. Lượt Full tạm dừng, không cộng vào kết quả tuần.

- [Thống kê CSV](../benchmarks/results/eda-2019-Nov.json) lưu số dòng theo ngày, giờ UTC, loại sự kiện và trường trống.
- [Bảng đo chung](../benchmarks/results/consolidated/ingestion_runs_summary.csv) giữ số lần lặp và các chỉ tiêu đo được theo từng cấu hình. Xem [hướng dẫn tổng hợp](../benchmarks/results/README.md).
- [Demo ngày 11/12](../benchmarks/results/demo-week-20261211/reconcile.csv) và [Demo ngày 14/12](../benchmarks/results/demo-week-20261214/README.md) cùng dùng dữ liệu sạch. [E6](../benchmarks/results/e6-20261212/accounting.csv) dùng luồng có chèn lỗi. Chạy `python -m benchmarks.e6_audit benchmarks/results/e6-20261212` để kiểm tra lại log và kết quả E6.

## Câu hỏi luyện bảo vệ chéo

| Người trả lời | Câu hỏi | Ý cần trình bày |
|---|---|---|
| TV1 | Đọc thẳng CSV vào Spark có đủ không? | Phù hợp cho EDA. Kafka cho phép tách nhịp phát và nhịp ghi, phát lại theo offset, nhiều bên đọc độc lập. |
| TV2 | Tại sao phân vùng Bronze theo ngày? | Truy vấn giới hạn ngày có thể bỏ qua file ngoài phạm vi. Trong E5, Q2 chỉ đọc 1/2 file Delta sau tối ưu. |
| TV3 | Mất một broker có gây trùng dữ liệu? | RF 3 và minISR 2 duy trì ghi khi còn đủ replica. E4a đọc lại 30.000 ID. Khi phát lại ở phiên mới, MERGE theo event_id xử lý trùng. |
| TV4 | Vì sao E6 đúng dữ liệu nhưng có ba ngày báo lỗi? | Đối chiếu 11.593.895 ACK với 11.582.352 dòng sau lọc cho 11.543 bản trùng. Bộ đếm Spark ghi 11.948. Kiểm tra log chạy lại và ID trước khi kết luận. |
