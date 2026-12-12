# Chương 6. Thực nghiệm (tổng hợp E1–E6)

> Tổng hợp: TV4 Nguyễn Quốc Cường · Jira [BIG-55](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-55). Mỗi thành viên viết mục E của mình; file này giữ thứ tự, phương pháp chung và bảng trạng thái. **Mọi con số phải có file gốc trong `benchmarks/results/`.** Mục nào chưa có file gốc thì ghi *chờ số liệu*, không ước lượng.

## 6.1. Phương pháp chung

- **Dữ liệu:** cohort hữu hạn lấy từ dữ liệu thật, khác nhau theo thí nghiệm. E1, E2, E3: 100.000 dòng ngày 01/11/2019 (`data/sample/events_sample_100k.csv`). E4a: 30.000 sự kiện ngày 01/11. E4b: 20.000 dòng, dịch qua hai ngày 01–02/11. E5: 100.000 dòng, 50.000/ngày cho 01–02/11. E6: mức Demo (01–07/11) cho chất lượng, mức Full (cả tháng 11/2019) cho nạp Full. Mỗi mục E ghi rõ cohort, không gộp cohort khác nhau.
- **Lặp:** mỗi cấu hình ≥ 3 lần. Báo cáo trung bình kèm số lần (`n`); giữ cả outlier và lần chạy hỏng (thư mục `*-aborted-*`, `*-interrupted-*`) để minh bạch.
- **Ghi kết quả:** mỗi lần chạy ghi một dòng vào `benchmarks/results/ingestion_runs.csv` (`python -m benchmarks.ingestion_runs record` hoặc `record_run()`), sau đó `summarize --plot` tạo `ingestion_runs_summary.csv` và hình `ingestion_runs_<exp>.png`.
- **Kiểm chứng đúng:** mỗi thí nghiệm đối soát ID/số dòng (Kafka và Delta) trước khi tính tốc độ. Lần chạy đối soát lệch không được tính vào trung bình.
- **Môi trường:** một máy, Docker Compose. Ghi cấu hình CPU/RAM được cấp cho Docker trong README của từng run.

## 6.2. Bảng trạng thái và nguồn số liệu

| # | Câu hỏi (ch.1) | Người viết | Thư mục kết quả hợp lệ | Phần viết | Trạng thái |
|---|---|---|---|---|---|
| E1 Producer | Q1 | TV1 (bản chính thức), TV2 (sơ bộ) | `benchmarks/results/e1-90bf9d90f03040f7b7ae897bb375ca34/` (13 cấu hình × 3 lần, 39/39 đối soát đủ ID); `e1-39664f…` là lượt sơ bộ 1 lần/cấu hình | `e1-90bf…/summary.md`, [ch06_ingestion_experiments.md § E1](ch06_ingestion_experiments.md) | Có số liệu |
| Nạp mức Demo 01–07/11 | Q2, Q4 | TV1 | `benchmarks/results/demo-week-20261211/` (11.570.698 sự kiện, `verify` 7/7 khớp) | `demo-week-20261211/README.md` | Có số liệu |
| E2 Partition/worker | Q2 | TV2 | `benchmarks/results/e2-d388f52197a44fce85c75bba01f92448/` (24/24 trial PASS) | [ch06_ingestion_experiments.md § E2](ch06_ingestion_experiments.md) | Có số liệu |
| E3 Độ trễ / file nhỏ | Q3 | TV3 | `benchmarks/results/e3-3eb2dde82e154bf09283424977d28cf6/` (18 trial) | [ch04_storage.md](ch04_storage.md), `e3-…/ANALYSIS.md` | Có số liệu |
| E4a Tắt broker | Q4 | TV2 | `benchmarks/results/e4a-94ec1edd1439492d85d4c1e54111461b/` | [ch06_ingestion_experiments.md § E4a](ch06_ingestion_experiments.md) | Có số liệu |
| E4b Kill Spark | Q4 | TV3 | `benchmarks/results/e4b-1016f257a6024eb085ee425572dbdaea/` (PASS); hai thư mục `e4b-8e36…`, `e4b-d30b…` là lần thử hỏng, giữ làm bằng chứng | [ch04_storage.md](ch04_storage.md) | Có số liệu |
| E5 Định dạng/phân vùng | Q3 | TV3 | `benchmarks/results/e5-e385de717a4a4bfd8994c96ad3906ce6/` (PASS); `e5-7441…` là lần khởi động hỏng | `e5-…/publication/README.md` | Có số liệu |
| E6 Chất lượng (0,1% hỏng + 0,1% trùng) | Q4 | TV4 | `benchmarks/results/e6-20261212/` (dữ liệu đúng 7/7 ngày; bộ đếm drop lệch 3/7) | mục 6.8 | Có số liệu, [BIG-49](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-49) |
| E6 Nạp Full (2019-Nov) | Volume | TV4 | *chưa có* | mục 6.9 | **Chờ số liệu**, [BIG-50](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-50) |

## 6.3–6.7. E1–E5

Ghép nguyên văn từ phần của từng thành viên (đường dẫn ở bảng 6.2). Khi ghép:

- Bảng/hình đánh số `Bảng 6.N`, `Hình 6.N`, chú thích ghi nguồn `benchmarks/results/<run>/<file>`.
- Không trộn cohort khác nhau vào một bảng trung bình (ví dụ E4b và E5 dùng hai cohort khác nhau).
- Câu kết luận của mỗi E trả lời câu hỏi tương ứng ở ch.1, ngắn gọn; phân tích đánh đổi để ở chương 8.

## 6.8. E6 — chất lượng dữ liệu

Kịch bản: simulator phát lại 01–07/11/2019 với `--faults` (seed 42). `fault_injector` chèn khoảng 0,1% bản ghi hỏng (7 kiểu) và 0,1% bản trùng `event_id`, ghi manifest `faults_<ngày>_seed42.json` gồm `event_id` và `error_reason` mong đợi. Mỗi ngày được drain riêng bằng `--available-now` vào namespace cô lập `s3a://lake/e6-20261212/`. Sau đó `src/monitoring/e6_quality.py` đối chiếu theo từng `event_id`: bronze = nguồn = số id duy nhất; mọi id hỏng nằm trong quarantine đúng luật; mỗi id trùng xuất hiện đúng một lần trong bronze; số drop của dedup có trạng thái bằng số trùng đã chèn; không có dòng quarantine nào ngoài manifest.

**Bảng 6.8.** Kết quả E6 theo ngày. Nguồn: `benchmarks/results/e6-20261212/e6.csv`.

| Ngày | Nguồn = bronze = id duy nhất | Hỏng chèn = vào quarantine | Sai luật | Trùng chèn = id một lần ở bronze | Drop đo được | Đạt (chặt) |
|---|---:|---:|---:|---:|---:|---|
| 01/11 | 1.445.360 | 1.470 | 0 | 1.452 | 1.452 | Có |
| 02/11 | 1.555.538 | 1.528 | 0 | 1.504 | 1.504 | Có |
| 03/11 | 1.567.774 | 1.612 | 0 | 1.512 | 1.512 | Có |
| 04/11 | 1.793.128 | 1.825 | 0 | 1.770 | 1.770 | Có |
| 05/11 | 1.717.244 | 1.766 | 0 | 1.730 | 1.814 | Không |
| 06/11 | 1.694.821 | 1.637 | 0 | 1.735 | 1.845 | Không |
| 07/11 | 1.796.833 | 1.816 | 0 | 1.840 | 2.051 | Không |
| **Tổng** | **11.570.698** | **11.654** | 0 | **11.543** | 11.948 | 4/7 |

- **Tầng dữ liệu đạt 7/7 ngày.** Toàn bộ 11.654 bản hỏng vào quarantine đúng `error_reason`. Toàn bộ 11.543 id trùng chỉ còn một bản ở bronze. Không có dòng quarantine nào không giải thích được. Bảy kiểu lỗi phân bố đều, mỗi kiểu khoảng 1.640–1.700 bản.
- **Bộ đếm drop lệch ở 05–07/11** (+84, +110, +211). Input của `foreachBatch` bằng đúng nguồn + hỏng ở cả 7 ngày, và Kafka nhận đúng nguồn + chèn. Vậy phần thừa không phải bản ghi thật mà là `numDroppedDuplicateRows` bị đếm lặp khi Spark chạy lại task sau mất executor/FetchFailed. Ba ngày này có 6–19 lần mất executor.
- **Tỷ lệ null ở bronze** (từ dữ liệu gốc): `category_code` 31,6–34,4%, `brand` 13,4–14,9%, `user_session` và `price` 0%.
- Trong lúc chạy có ba sự cố: lỗi MinIO 400 tạm thời, một batch làm counter Prometheus nhận giá trị âm, và Docker Desktop khởi động lại. Cả ba lần đều chạy tiếp từ cùng checkpoint, và MERGE insert-only không tạo bản trùng.

Kết luận: luật chất lượng tách đúng 100% bản ghi hỏng và trùng trên 11,57 triệu sự kiện. Tiêu chí chặt về bộ đếm drop chỉ đạt 4/7 vì metric của Spark không chịu được việc chạy lại task.

## 6.9. E6 — nạp mức Full (chờ số liệu)

Kịch bản: nạp cả tháng 11/2019 theo từng tuần (tránh đầy đĩa; Kafka retention theo dung lượng; VACUUM sau OPTIMIZE). Đo: tổng thời gian nạp, kích thước raw/bronze, throughput trung bình; `make verify` cho 30 ngày. Kết quả: `benchmarks/results/e6-full-<run>/`.

## 6.10. Đối chiếu với thang điểm

*Chờ điền theo thang điểm trong đề bài (mục đánh giá); chưa đối chiếu.* Mỗi dòng: yêu cầu của đề → mục/bảng/hình chứng minh trong báo cáo.
