# Chương 6. Thực nghiệm và kết quả

## 6.1. Thiết kế phép đo

Thí nghiệm chạy trên một máy Docker Desktop. Ba broker và các worker dùng chung tài nguyên. Mỗi phép đo xác định riêng điểm bắt đầu, điểm kết thúc và tập dữ liệu. E1 đo đến xác nhận Kafka, E2 đo truy vấn ghi Delta hữu hạn, E3 đo đến lúc bắt đầu micro-batch. Bởi vậy chênh lệch thông lượng giữa hai phép đo không thể quy trực tiếp cho chi phí Spark.

## 6.2. Tiêu chí kiểm chứng

E1, E2 và E3 lặp ba lần mỗi cấu hình. Các bảng ghi trung bình và độ lệch chuẩn mẫu khi có phép lặp. E5 dùng trung vị thời gian truy vấn. E4a, E4b và E6 là các kịch bản kiểm chứng tính đúng đắn. Các lần khởi động hỏng lưu riêng, không gộp vào thống kê. Mỗi thư mục kết quả lưu đầu vào, cấu hình hoặc log để có thể kiểm tra lại.

## 6.3. E1 — thông lượng và chi phí xác nhận

Mỗi lượt phát 100.000 sự kiện vào topic riêng có sáu partition và ba bản sao. Cả 39 lượt đều đọc lại đúng tập ID, kể cả số lần xuất hiện của từng ID. Máy dừng Spark trong phép đo này. Độ trễ ACK tính từ lúc gọi producer, bao gồm cả thời gian chờ trong hàng đợi.

Bảng 6.1. Thông lượng và độ trễ theo cấu hình. Dấu phẩy phân cách hàng nghìn và dấu chấm phân cách thập phân trong [bảng gốc E1](../benchmarks/results/e1-90bf9d90f03040f7b7ae897bb375ca34/summary.md).

| Cấu hình | Sự kiện/s ± SD | Tỷ số nén | ACK TB / p95 (ms) | Đạt |
| --- | ---: | ---: | ---: | ---: |
| none-acks1 | 21,921 ± 11,422 | 0.95 | 370 / 2,487 | 3/3 |
| none-acksall | 20,819 ± 8,122 | 0.95 | 780 / 1,699 | 3/3 |
| lz4-acks1 | 27,931 ± 3,961 | 2.64 | 22 / 69 | 3/3 |
| lz4-acksall | 28,685 ± 12,322 | 2.70 | 147 / 662 | 3/3 |
| zstd-acks1 | 32,398 ± 8,349 | 4.42 | 20 / 50 | 3/3 |
| zstd-acksall | 29,863 ± 10,671 | 4.75 | 157 / 482 | 3/3 |
| lz4-acksall-linger0 | 20,168 ± 6,397 | 2.66 | 526 / 1,696 | 3/3 |
| lz4-acksall-linger5 | 16,526 ± 6,007 | 2.68 | 278 / 965 | 3/3 |
| lz4-acksall-linger100 | 31,860 ± 8,408 | 2.79 | 209 / 764 | 3/3 |
| lz4-acksall-batch16k | 4,885 ± 2,755 | 2.38 | 9,223 / 16,042 | 3/3 |
| lz4-acksall-batch64k | 25,144 ± 8,609 | 2.72 | 420 / 893 | 3/3 |
| lz4-acksall-batch1024k | 22,200 ± 3,853 | 2.66 | 143 / 792 | 3/3 |
| api-batch500 | 6,221 ± 496 | 2.92 | – | 3/3 |

LZ4 với acks=all cho trung bình 28.685 sự kiện/s. Lô 16 KiB tạo hàng đợi dài hơn, còn gửi qua HTTP phải trả thêm chi phí kiểm tra dữ liệu. Chênh lệch giữa các thuật toán nén cần được đọc cùng độ lệch chuẩn.

## 6.4. E2 — partition và worker Spark

Nguồn: [BIG-31, PR24](https://github.com/CuongNguyen-0712/ClickFlow/pull/24), `benchmarks/results/e2-d388f52197a44fce85c75bba01f92448/`. Mã runner được giữ nguyên ở `c1be4ca`, shared benchmark ở `4fcb0b3`. Ma trận 1/3/6/12 partition × 1/2 worker × 3 lần lặp đã hoàn tất: **24/24 đạt**, mỗi phép đo 100.000 dòng cùng mẫu và hash cohort như E1.

Mọi ca đều có 100.000 ACK, đọc lại 100.000 ID tại Kafka và Delta, không missing/duplicate/unexpected, lag offset cuối 0.

Bảng 6.2. Thông lượng ghi Delta theo số partition và worker.

| Partition | 1 worker: trung bình ± SD (dòng/s) | 2 worker: trung bình ± SD (dòng/s) |
|---:|---:|---:|
| 1 | 4.576,15 ± 698,96 | 3.565,71 ± 406,79 |
| 3 | 4.569,68 ± 160,64 | 4.337,63 ± 184,84 |
| 6 | 3.750,01 ± 341,16 | 3.647,16 ± 180,48 |
| 12 | 3.782,79 ± 105,91 | 3.656,34 ± 119,26 |

![Hình 6.1. thông lượng query hữu hạn, trung bình và độ lệch chuẩn mẫu](figures/e2-bronze-throughput.png)

SD là độ lệch chuẩn mẫu của ba lần lặp, không phải khoảng tin cậy. Đồng hồ đo bắt đầu trước `writeStream.start` và kết thúc khi progress xác nhận đủ cohort; gồm khởi động query và commit Delta, không gồm khởi động JVM/session hay tạo bảng ban đầu. Cohort đã được nạp vào Kafka trước query; cột dòng/s là thông lượng query Delta hữu hạn, không phải throughput producer hoặc consumer-group lag.

Mẫu này chưa cho thấy lợi ích ổn định khi tăng từ một lên hai worker. Hai nhóm worker được chạy theo thứ tự, các mức partition cũng theo thứ tự tăng dần; startup, overhead và dao động trên một host chưa được tách riêng. Không suy ra quy luật mở rộng tuyến tính hoặc lựa chọn tối ưu cho toàn tháng; giữ mặc định topic chung 6 partition. Probe chỉ xử lý C3 hợp lệ vào bảng benchmark C4 riêng, chưa kiểm chứng production quality/quarantine/dedup.

`summary.json`, `summary.csv`, `trials.csv` và PNG/SVG là đầu ra trực tiếp. `full-evidence.tar.xz` giữ nguyên byte của 120 manifest/log/result; `raw-evidence-index.json` ghi SHA-256 và xác nhận giải nén đọc lại đủ file. Hai lượt thử thất bại trước đó được giữ ở thư mục failed/interrupted riêng, không đưa vào bảng. Ảnh trong `ui/` gắn đúng run/case và xác nhận một/hai worker cùng query RUNNING; ảnh query lúc startup có rate NaN chỉ dùng làm bằng chứng trạng thái.


## 6.5. Độ trễ và số file

**E3 — trigger và file nhỏ.** Mỗi trial dùng 100.000 dòng thật, ba trial/cấu hình,
18 trial tổng 1,8 triệu dòng đo. Bảng 6.3 lấy trực tiếp từ
[summary.csv](../benchmarks/results/e3-3eb2dde82e154bf09283424977d28cf6/summary.csv).

| Trigger(s) | Target replay | p95(s), mean±SD | File nhỏ, mean±SD | Pace miss/3 |
|---:|---:|---:|---:|---:|
| 5 | 100x | 6,911±3,478 | 7,00±1,00 | 0 |
| 10 | 100x | 56,138±50,855 | 3,00±1,00 | 2 |
| 30 | 100x | 28,315±0,081 | 2,00±0,00 | 0 |
| 5 | 1000x | 5,758±1,880 | 1,67±0,58 | 0 |
| 10 | 1000x | 7,586±2,565 | 1,33±0,58 | 0 |
| 30 | 1000x | 14,794±10,000 | 1,00±0,00 | 0 |

E3 đo hiệu `ingested_at-produced_at` đến đầu micro-batch, **chưa gồm Delta
commit**. Bảng là mean của percentile từng trial và sample SD, không phải
percentile gộp/CI. Tại target 100x, hai cell đạt pace đầy đủ cho thấy trigger 5 s
có nhiều file hơn và p95 thấp hơn 30 s. Cell 10 s/100x có hai pacing miss, nên không
dùng để suy tác động riêng của trigger tại actual 100x. Cohort 1000x chỉ phát
khoảng 3,452 giây; pha đầu vào ảnh hưởng mạnh. Cả 48 file sau warmup đều <16 MiB.
[Phân tích E3](../benchmarks/results/e3-3eb2dde82e154bf09283424977d28cf6/ANALYSIS.md).

## 6.6. E4a — dừng một broker dưới tải

Nguồn: [BIG-30, PR23](https://github.com/CuongNguyen-0712/ClickFlow/pull/23), `benchmarks/results/e4a-94ec1edd1439492d85d4c1e54111461b/result-summary.json` cùng gói full-evidence.json.gz chứa log, snapshot ISR và manifest. Mẫu gồm 30.000 dòng, tốc độ phát đặt 200 sự kiện/giây, 6 partition, RF3/minimum ISR2, acks=all, LZ4, idempotence. Connect tạm dừng trong phép đo; Kafka UI vẫn chạy để ghi hình.

Bảng 6.4. Kết quả khi dừng Kafka broker thứ hai.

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

![Hình 6.2. ISR tối thiểu quan sát được sau khi Docker start trả về](figures/e4a-isr-recovery.png)

Biểu đồ dùng 14 snapshot metadata thật, lấy ISR nhỏ nhất trong sáu partition. Lần đầu quan sát đủ ba replica cách mốc lệnh Docker start trả về khoảng 13 giây; khoảng lấy mẫu xấp xỉ một giây. Trường log lịch sử có tên `restart_requested` nhưng được runner ghi sau khi lệnh start đã trả về, vì vậy đây là mốc gốc trên trục thời gian. Đường nối chỉ hỗ trợ đọc các điểm quan sát, không chứng minh thời điểm chuyển ISR chính xác giữa hai lần poll. JSON nguồn và SHA-256 nằm ở `figures/e4a-isr-recovery.source.json`; script `report/render_ingestion_figures.py` tái tạo PNG/SVG từ result-summary.json của PR23, với Matplotlib trong `benchmarks/e2-requirements.txt` của PR24.

Khoảng 120,781 giây là cửa sổ lệnh Docker được runner ghi nhận; thời điểm tiến trình Kafka thực sự ngừng/sẵn sàng có thể khác. Không dùng giá trị này làm thời lượng mất khả dụng chính xác của broker.

Hash multiset ID kỳ vọng, Kafka và Delta cùng là `361c51619ca6ea08afae7cf6a39bea6abefa8dc00f5499beaa317ba3ba3a476a`. Việc đếm ACK trong outage yêu cầu cả thời điểm submit và callback đều thuộc pha broker đã dừng; không lấy ACK trễ của dữ liệu gửi trước đó làm bằng chứng chịu tải mới.

Query Delta hữu hạn mất 157,768 giây, gồm thời gian nạp có rate limit và khởi động streaming. Vì vậy 190,15 dòng/giây ở phép này phản ánh kịch bản chịu lỗi có giới hạn tốc độ, không phải sức chịu tải cực đại. Probe dùng C3 hợp lệ và vùng benchmark riêng; kết quả không kiểm chứng toàn bộ luật chất lượng/replay của pipeline Storage.

Video Kafka UI đi kèm PR23 dài 51,2 giây, phát nhanh 4x, ghi 41 ảnh thật trong cửa sổ 09:21:31,917–09:24:51,896 UTC. Mỗi frame có timestamp và chỉ mục nguồn; diễn biến hiển thị 3→2→3 broker. Không dùng nhãn UI thay cho đối soát ID và offset ở bảng trên.

### E4b — phục hồi sau khi dừng Spark

**E4b — lỗi driver.** Khi Delta có 6.000 dòng nhưng checkpoint mới xác nhận
1.000, controller gửi SIGKILL tới đúng driver đang nhận dữ liệu; producer vẫn
chạy và đã ACK 7.123 message. Recovery giữ query ID/checkpoint binding, tạo run ID
mới. Batch có 5.000 dòng đã ghi được replay với 0 insert, 5.000 lượt MERGE bỏ qua.

Bảng 6.5. Dữ liệu phục hồi sau lỗi Spark driver.

| Event-date nguồn thử | Source | Bronze | Quarantine | match |
|---|---:|---:|---:|---|
| 2019-11-01 | 10027 | 10027 | 0 | true |
| 2019-11-02 | 9973 | 9973 | 0 | true |

Đối soát và so sánh giá trị xác nhận 20.000 ID duy nhất, 0 mất/thừa/sai trường;
cả 15 trường của 6.000 dòng trước kill giữ nguyên. E4b dùng 20.000 dòng từ mẫu 100.000 dòng với
timestamp **đã dịch qua hai ngày**, toàn bộ là dữ liệu hợp lệ. Nó không kiểm
chứng lỗi broker, C5 hỗn hợp hay transaction chung nhiều bảng. Counter 5.000
lượt replay không được trừ thêm vào 20.000 thông điệp nguồn.
[Nguồn E4b](references_storage.md#e4b).


## 6.7. Định dạng và phân vùng

**E5 — định dạng và layout.** Cohort khác E4b: 100.000 dòng timestamp gốc, 50.000 dòng/ngày
01–02/11/2019. Tám cấu hình dùng cùng chín cột C1+event_date; ba truy vấn có
ba lần/cell, tổng 72 trial, mọi kết quả và multiset đều khớp.

Bảng 6.6. Dung lượng hoạt động và trung vị thời gian truy vấn.

| Cấu hình | Active MiB | Active files | Q1/Q2/Q3 median(ms) |
|---|---:|---:|---|
| CSV flat | 13,706 | 8 | 249,8 / 249,2 / 311,3 |
| CSV partitioned | 12,657 | 16 | 239,3 / 162,5 / 211,6 |
| JSON gzip flat | 3,610 | 8 | 290,6 / 279,2 / 297,8 |
| JSON gzip partitioned | 3,539 | 16 | 306,1 / 150,3 / 217,5 |
| Delta flat trước | 3,869 | 8 | 994,4 / 1044,0 / 1021,9 |
| Delta flat sau | 2,349 | 1 | 385,3 / 314,9 / 407,7 |
| Delta partitioned trước | 3,937 | 16 | 1067,6 / 1117,8 / 860,5 |
| Delta partitioned sau | 2,354 | 2 | 403,2 / 312,8 / 341,8 |

Q1: daily event types/users; Q2: top product activity/revenue; Q3: user/product
lookup. Nguồn [comparison.csv](../benchmarks/results/e5-e385de717a4a4bfd8994c96ad3906ce6/comparison.csv),
MiB=2^20bytes. Delta partitioned giảm 16→2 file; 36/36 trial partitioned chứng minh
pruning (8/16 file trước, 1/2 file sau). OPTIMIZE và ZORDER được áp dụng đồng thời.
Physical footprint Delta flat/partitioned vẫn 6,231/6,316 MiB do giữ lịch sử;
hai version cùng bảng chia sẻ physical directory, không cộng trùng chúng.

CSV/JSON nhanh hơn Delta trong cohort nhỏ này. Wall time gồm reader/view,
planning, execute và collect; JVM/OS/MinIO cache warm, không cache kết quả Spark.
Không suy rộng thành ưu thế định dạng trên toàn tháng hoặc multi-host. Các
benchmark giải thích đánh đổi của thiết kế; không tự thay trigger mặc định 10 s
hay chứng minh một cấu hình tối ưu toàn cục. Bảng/biểu đồ chi tiết dành chương 6–7
nằm ở [bản publication E5](../benchmarks/results/e5-e385de717a4a4bfd8994c96ad3906ce6/publication/README.md).

## 6.8. E6 — chất lượng dữ liệu

Kịch bản: simulator phát lại 01–07/11/2019 với `--faults` (seed 42). `fault_injector` chèn khoảng 0,1% bản ghi hỏng (7 kiểu) và 0,1% bản trùng `event_id`, ghi manifest `faults_<ngày>_seed42.json` gồm `event_id` và `error_reason` mong đợi. Mỗi ngày được drain riêng bằng `--available-now` vào namespace cô lập `s3a://lake/e6-20261212/`. Sau đó `src/monitoring/e6_quality.py` đối chiếu theo từng `event_id`: bronze = nguồn = số id duy nhất; mọi id hỏng nằm trong quarantine đúng luật; mỗi id trùng xuất hiện đúng một lần trong bronze; số drop của dedup có trạng thái bằng số trùng đã chèn; không có dòng quarantine nào ngoài manifest.

**Bảng 6.7.** Kết quả E6 theo ngày. Nguồn: `benchmarks/results/e6-20261212/e6.csv`.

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

- **Tầng dữ liệu đạt 7/7 ngày.** Toàn bộ 11.654 bản hỏng vào quarantine đúng `error_reason`. Toàn bộ 11.543 id trùng chỉ còn một bản ở bronze. Không có dòng quarantine nào không giải thích được. Bảy kiểu lỗi phân bố đều, mỗi kiểu khoảng 1.637–1.698 bản.
- **Bộ đếm drop lệch ở 05–07/11** (+84, +110, +211). Input của `foreachBatch` bằng đúng nguồn + hỏng ở cả 7 ngày, và Kafka nhận đúng nguồn + chèn. Chênh lệch 405 lượt phù hợp với giả thuyết bộ đếm tích lũy cả lần thực thi lại sau lỗi executor hoặc FetchFailed. Ba ngày này có 6–19 lần mất executor.
- **Tỷ lệ null ở bronze** (từ dữ liệu gốc): `category_code` 31,6–34,4%, `brand` 13,4–14,9%, `user_session` và `price` 0%.
- Trong lúc chạy có ba sự cố: lỗi MinIO 400 tạm thời, một batch làm counter Prometheus nhận giá trị âm, và Docker Desktop khởi động lại. Cả ba lần đều chạy tiếp từ cùng checkpoint, và MERGE insert-only không tạo bản trùng.

Bảy ngày đều đạt tiêu chí dữ liệu. Riêng bộ đếm Spark khớp 4/7 ngày. Để xác định nguyên nhân của 405 lượt ghi thừa, cần đối chiếu bộ đếm theo từng lần Spark thực thi lại tác vụ.


**Đối soát độc lập theo luồng.** Trong [bảng kiểm toán E6](../benchmarks/results/e6-20261212/accounting.csv), tổng số sự kiện được producer xác nhận là 11.593.895. Cộng số dòng ở đầu vào của từng batch đã ghi, tính mỗi mã batch một lần trong ngày, thu được 11.582.352. Chênh lệch là 11.543, đúng bằng số bản trùng đã chèn. Cả bảy ngày đều khớp theo phép kiểm này, đồng thời cột strict_match giữ kết quả của bộ đếm gốc. Phép trừ chỉ hợp lệ cho lần chạy cô lập có số bản đến muộn bằng 0 và đủ log giao nhận.

## 6.9. Phạm vi nghiệm thu và kiểm tra lại kết quả

Phạm vi nghiệm thu gồm bảy ngày UTC từ 01 đến hết 07/11/2019. Simulator phát tuần tự bằng một tiến trình để tránh đẩy watermark vượt qua dữ liệu của ngày trước. Trong lượt ngày 14/12/2026, Kafka xác nhận 11.570.698 sự kiện trong 618,7 giây, trung bình 18.701,5 sự kiện/giây. Sau khi phát xong, Spark chạy 28 phút 35 giây tính cả thời gian khởi động và dừng. Hai khoảng đo này thuộc hai giai đoạn nối tiếp.

Spark ghi đủ 11.570.698 dòng qua 24 batch. Delta phiên bản 24 có 31 tệp đang hoạt động, tổng cộng 995.157.417 byte. Lệnh `python -m benchmarks.check_demo_week` đối chiếu log, manifest, báo cáo JSON và [bảng kết quả](../benchmarks/results/demo-week-20261214/reconcile.csv) của hai lượt ngày 11 và 14/12 với EDA. Bảng 7.1 trình bày kết quả chung theo ngày.

## 6.10. Đối chiếu với thang điểm giữa kỳ

Bảng 6.8 dẫn tới bằng chứng cho từng tiêu chí ở mục 6.2, trang 5 của đề học phần Nhập môn Dữ liệu lớn. Cột điểm ghi trọng số tối đa do giảng viên quy định.

| Tiêu chí | Điểm tối đa | Minh chứng trong báo cáo |
|---|---:|---|
| Hoàn thành hệ thống theo phạm vi | 2,5 | Mục 1.1 và 3.5–3.6 xác định giao diện Kafka → MinIO. Bảng 7.1 đối soát đủ bảy ngày, mục 7.4 xác nhận phân vùng. |
| Thiết kế và triển khai kỹ thuật | 2,0 | Hình 4.1 và 5.1, hợp đồng C1–C5, cấu hình Kafka, checkpoint và cơ chế MERGE ở chương 4. |
| Thực nghiệm và bằng chứng hoạt động | 2,0 | Bảng 6.1–6.7, ảnh Grafana, Kafka UI, log E4 và phép kiểm độc lập E6. |
| Đặc trưng Big Data và khả năng mở rộng | 1,5 | Mục 1.3, hình 3.1 và E2. Ma trận 24 lượt đo kiểm tra từ 1 đến 12 partition và 1–2 worker trên cùng máy. |
| Phân tích kết quả và thảo luận | 1,0 | Chương 8 phân tích độ trễ, file nhỏ, đánh đổi độ bền và sai lệch bộ đếm. Chương 9 nêu giới hạn khi mở rộng. |
| Chất lượng báo cáo và khả năng tái lập | 1,0 | Chương 5 và phụ lục H hướng dẫn chạy từ mẫu 100.000 dòng. Có mã nguồn, cấu hình, nguồn số liệu, phân công và khai báo AI. |
| **Tổng** | **10,0** | **Sáu tiêu chí theo đề** |

Kết quả bảy ngày áp dụng cho luồng sạch. E4 kiểm tra phục hồi trong tình huống gây lỗi có kiểm soát. E6 dùng cùng khoảng ngày với dữ liệu được chèn lỗi riêng.
