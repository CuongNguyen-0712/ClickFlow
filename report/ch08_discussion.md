# Chương 8. Thảo luận


## 8.1. Trả lời bốn câu hỏi kỹ thuật

**Q1 — Cấu hình producer nào cho thông lượng cao mà vẫn không mất dữ liệu?** (E1, `benchmarks/results/e1-90bf9d90f03040f7b7ae897bb375ca34/summary.md`, 100.000 sự kiện thật, 3 lần/cấu hình, 39/39 lần đối soát đủ ID)

- Với acks=all và idempotence, ba kiểu nén cho thông lượng trung bình 20.819 ± 8.122 (none), 28.685 ± 12.322 (lz4), 29.863 ± 10.671 (zstd) sự kiện/s. SD chồng lấn nhau nên **không khác biệt rõ về thông lượng**.
- Khác biệt rõ nằm ở tỷ lệ nén: 0,95 (none), 2,70 (lz4), 4,75 (zstd). Nén giảm byte trên đĩa Kafka và mạng từ 2,7 đến 4,7 lần.
- acks=1 so với acks=all: thông lượng không khác biệt rõ (lz4: 27.931 ± 3.961 so với 28.685 ± 12.322). Latency ACK trung bình tăng từ 22 ms lên 147 ms, vì acks=all chờ đủ ISR. Đây là cái giá của độ bền.
- `batch.size` quá nhỏ làm giảm thông lượng: lz4/all/16 KiB chỉ đạt 4.885 ± 2.755 sự kiện/s, p95 ACK 16 s. Từ 64 KiB trở lên không khác biệt rõ.
- Đường HTTP qua Collector API đạt 6.221 ± 496 sự kiện/s, khoảng 4–5 lần chậm hơn producer trực tiếp. Đây là chi phí của kiểm tra schema C3 và một bước mạng thêm.
- **Kết luận Q1:** giữ acks=all + idempotence + lz4, `batch.size` 256 KiB. zstd đáng cân nhắc khi đĩa/mạng là giới hạn, không phải để tăng thông lượng.

**Q2 — Thông lượng bronze tăng thế nào theo partition và worker?** (E2, `benchmarks/results/e2-d388f52197a44fce85c75bba01f92448/summary.csv`, 24/24 trial)

- Thông lượng ghi bronze nằm trong khoảng 3.565–4.576 bản ghi/s ở mọi tổ hợp 1/3/6/12 partition × 1/2 worker. Cao nhất là 1 partition/1 worker (4.576 ± 699), và **tăng partition hay worker không làm tăng thông lượng**.
- Nguyên nhân: cả cụm chạy trên một máy, mẫu hữu hạn 100.000 dòng nên chi phí khởi động stream và commit Delta chiếm phần lớn thời gian. Thêm worker chỉ thêm chi phí điều phối khi CPU và đĩa là của chung.
- Nạp mức Demo (`benchmarks/results/demo-week-20261211/`) cho cùng kết luận ở quy mô 11,57 triệu sự kiện: Spark ghi khoảng 2,5–4 nghìn dòng/s và là nút cổ chai, chậm hơn tốc độ phát ×1000 khoảng 4–8 lần.
- **Kết luận Q2:** trong ma trận đã đo trên một máy, tăng số worker chưa cho thấy lợi ích ổn định. Partition nên chọn theo song song hoá mục tiêu khi có nhiều máy (6 partition hiện tại ≥ 4 core của 2 worker), không chọn theo kết quả một máy.

**Q3 — Trigger đánh đổi độ trễ và số file nhỏ thế nào?** (E3 `benchmarks/results/e3-3eb2dde82e154bf09283424977d28cf6/`, E5 `benchmarks/results/e5-e385de717a4a4bfd8994c96ad3906ce6/publication/`)

- Trigger 5 s cho p50 khoảng 2,7–2,8 s nhưng sinh 7,00 ± 1,00 file mỗi lần chạy ở ×100. Trigger 30 s cho p50 13–15 s và chỉ 1–2 file.
- Cấu hình 10 s ở ×100 có 2 pace miss và SD lớn (p50 37,9 ± 36,5 s). Không dùng hàng này để kết luận xu hướng; xem `ANALYSIS.md` của E3.
- File nhỏ tốn kém khi đọc: trong E5, Delta trước OPTIMIZE có 8–16 file active và trung vị thời gian truy vấn từ 860,5 đến 1.117,8 ms. Sau OPTIMIZE ZORDER còn 1–2 file, 2,35 MiB thay vì 3,87–3,94 MiB, truy vấn còn 312,8–407,7 ms (nhanh khoảng 2,5–3,6 lần). Với CSV và JSON gzip, bản partition theo ngày nhanh hơn ở truy vấn lọc theo ngày Q2 (162 so với 249 ms với CSV; 150 so với 279 ms với JSON) nhờ pruning; với Delta sau OPTIMIZE hai bản không khác biệt rõ ở cỡ 100.000 dòng.
- **Kết luận Q3:** trigger 10 s là điểm cân bằng cho demo. Ở ×1000, trung vị độ trễ trung bình của trigger 10 s đạt 6,02 s, và phần file nhỏ còn lại được thu gom bằng OPTIMIZE hằng ngày cho partition đã đóng.

**Q4 — Có mất hay nhân đôi dữ liệu khi lỗi, và luật chất lượng có tách đúng không?**

- E4a (`benchmarks/results/e4a-94ec1edd1439492d85d4c1e54111461b/`): dừng broker `kafka-2` 120 s khi đang phát 200 sự kiện/s. Kết quả 0 mất, 0 trùng, 0 lạ; 6/6 partition về lại ISR 3 sau 13 s kể từ khi broker khởi động. Đúng thiết kế RF 3, minISR 2: mất một broker vẫn ghi được.
- E4b (`benchmarks/results/e4b-1016f257a6024eb085ee425572dbdaea/`): SIGKILL driver Spark ngay sau Delta commit và trước checkpoint commit (khe nguy hiểm nhất). Job phục hồi từ checkpoint và đối soát khớp 2/2 ngày (10.027 và 9.973 dòng), không có bản ghi nào bị ghi hai lần.
- Nạp mức Demo: driver chết vì hết RAM giữa chừng, chạy lại cùng checkpoint; 7/7 ngày khớp, 11.570.698 dòng. Lần kiểm chứng 01/11 của TV4 (`benchmarks/results/verification-20261211/`) cũng sống sót qua một lần hết RAM và vẫn khớp 1.445.360/1.445.360.
- E6 (`benchmarks/results/e6-20261212/`): chèn 11.654 bản hỏng và 11.543 bản trùng vào 11.570.698 sự kiện của 01–07/11. Tất cả bản hỏng vào quarantine đúng luật, mỗi id trùng còn đúng một bản ở bronze, bronze = nguồn cả 7 ngày. Điểm yếu nằm ở quan sát chứ không ở dữ liệu: `numDroppedDuplicateRows` đếm lặp khi Spark chạy lại task sau mất executor (+84 đến +211 mỗi ngày ở 05–07/11). Vì `make verify` dùng bộ đếm này trong phương trình đối soát, nó có thể báo `match=false` dù dữ liệu đúng. Hướng sửa là đối soát bằng số đếm trên bảng (bronze, quarantine) và offset Kafka thay vì cộng metric.

## 8.2. Đánh đổi độ trễ – file nhỏ

Trigger ngắn giảm độ trễ nhưng tăng số file nhỏ (E3). Trong E5, trung vị thời gian truy vấn giảm khoảng 2,5–3,6 lần sau khi áp dụng đồng thời OPTIMIZE và ZORDER. Hệ thống chọn trigger 10 s cộng OPTIMIZE ZORDER hằng ngày cho partition đã đóng, chấp nhận độ trễ vài giây để giữ số file ổn định. Chi phí là lịch sử Delta lớn hơn (6,2–6,3 MiB vật lý so với 2,35 MiB active trong E5) cho tới khi VACUUM xoá file cũ sau thời gian giữ.

## 8.3. Đánh đổi acks – thông lượng – độ bền

acks=all không làm giảm thông lượng đo được ở E1 mà chỉ tăng latency ACK (22 ms → 147 ms với lz4), vì producer gom lô và gửi song song. Đổi lại, kết hợp với minISR 2 và idempotence, hệ thống chịu được mất một broker mà không mất và không nhân đôi dữ liệu (E4a). Trên một máy, độ bền của RF 3 chỉ bảo vệ khỏi lỗi tiến trình, không bảo vệ khỏi lỗi đĩa hay mất điện.

## 8.4. Hạn chế

- **Một máy:** 3 broker, 2 worker Spark và MinIO chia chung CPU, RAM và đĩa. Kết quả E2 không phản ánh khả năng mở rộng trên cụm thật.
- **RAM:** VM Docker khoảng 7,5–7,8 GB không đủ cho micro-batch 500.000 dòng khi bảng bronze đã lớn. Nạp mức Demo và lần kiểm chứng 01/11 đều gặp `Cannot allocate memory` và phải chạy lại với `max_offsets_per_trigger` 100.000.
- **Giới hạn mẫu.** E1–E5 dùng các tập 20.000–100.000 dòng. Tuần nghiệm thu chưa bao gồm ngày 16/11 có 6.502.957 sự kiện. Tốc độ quan sát được trong tuần đầu chưa đủ để dự báo thời gian xử lý ngày cao điểm.
- **Số lần lặp:** 3 lần/cấu hình đủ để thấy SD lớn ở E1/E3 nhưng không đủ để kiểm định thống kê; chương này chỉ kết luận khi chênh lệch vượt SD.
- **Độ trễ khi backlog:** p50 `produced_at → ingested_at` ở mức Demo lên tới hàng nghìn giây do Spark chậm hơn tốc độ phát. Đây không phải độ trễ ở tải bình thường; độ trễ đó lấy từ E3.

## 8.5. Khi dữ liệu đến nhanh hơn tốc độ ghi

![Hình 8.1. Độ trễ theo ngày sự kiện trong lượt Demo tăng tốc](figures/ch08_demo_latency.png)

Nguồn là trường `ingestion_latency` trong bảy tệp `verify-2019-11-DD.json` của [lượt Demo](../benchmarks/results/demo-week-20261211/README.md). Mỗi điểm dùng toàn bộ bản ghi có thời điểm phát trong ngày. Đồ thị đổi giây sang phút và làm tròn đến một chữ số thập phân.

Ngày đầu có p95 khoảng 6,5 phút. Đến ngày 05/11, p95 đạt 26,7 phút. Hai ngày cuối tăng mạnh lên 85,2 và 109,1 phút. Trục ngang thể hiện ngày lịch sử được mô phỏng, còn độ trễ tính theo đồng hồ của lần chạy thực tế. Kết quả bao gồm thời gian chờ khi hệ thống gián đoạn và xử lý phần tồn đọng.

Mục tiêu truy vấn được trong vài chục giây ở chương 1 **chưa đạt trong lượt Demo tăng tốc**. Riêng thời gian chờ đến đầu batch đã vượt ngưỡng này, dù dữ liệu cuối cùng khớp cả bảy ngày. Khi đánh giá hệ thống cần báo cáo đồng thời tính đầy đủ và độ trễ. Chỉ theo dõi số ACK có thể bỏ sót tình trạng hàng đợi tăng nhanh.

Để xác định tốc độ vận hành bền vững, lần thử kế tiếp cần giữ nguyên số partition, worker và trigger, sau đó tăng dần tốc độ phát. Ở mỗi mức, đo số bản ghi đang chờ và p95 qua nhiều batch liên tiếp, đồng thời ghi thời điểm Delta commit để đánh giá khi nào dữ liệu thực sự truy vấn được. Nếu hàng đợi tiếp tục tăng, giảm tốc độ phát trước khi cân nhắc bổ sung tài nguyên.
