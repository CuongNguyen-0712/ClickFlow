# Sử dụng AI

Mỗi thành viên khai báo công cụ AI đã dùng, cho việc gì và cách kiểm chứng đầu ra. Nguyên tắc chung của nhóm: mọi con số trong báo cáo lấy từ file gốc trong `benchmarks/results/`, không lấy từ câu trả lời của AI; mã do AI viết phải qua test (`python run.py test`) và review PR như mã thường.

| Thành viên | Công cụ | Dùng cho | Cách kiểm chứng |
|---|---|---|---|
| TV1 Thơ Trần | *(tự điền)* | | |
| TV2 Tiến An | *(tự điền)* | | |
| TV3 Thanh Trúc | *(tự điền)* | | |
| TV4 Nguyễn Quốc Cường | Claude Code (agent trên repo) | Đọc task Jira BIG-46/47/48/51/55/59/65, sinh mã và tài liệu cho PR [#26](https://github.com/CuongNguyen-0712/ClickFlow/pull/26)–[#30](https://github.com/CuongNguyen-0712/ClickFlow/pull/30) và PR BIG-59: chuyển manifest qua `make verify`, dashboard Grafana, bảng `ingestion_runs`, mục lỗi thường gặp trong runbook, `architecture.png`, khung và bản nháp chương 1/5/6/7, file này và `contribution.md`; cập nhật comment Jira | Unit test mới (`tests/test_reconcile.py`, `tests/test_ingestion_runs.py`) và toàn bộ suite; dashboard kiểm bằng Grafana 11.3.0 thật (provisioned); số liệu trong chương đối chiếu với README/runbook/`benchmarks/results`; phần chưa chạy trên stack thật (`make verify` 01/11, E6, nạp Full, ảnh demo) được ghi rõ là *chờ*, không điền số |

Giới hạn đã biết: AI không chạy được các thí nghiệm cần stack Docker đầy đủ hoặc người thật (chạy thử trên máy sạch, tập trả lời câu hỏi). Các phần đó do thành viên thực hiện và ghi kết quả gốc.
