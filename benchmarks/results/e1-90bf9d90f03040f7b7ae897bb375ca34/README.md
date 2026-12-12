# E1 — Thông lượng producer (lượt chính thức, 11/12/2026)

Chạy lại bằng: `PYTHON=.venv/Scripts/python bash benchmarks/e1_producer.sh`. Lượt này dùng harness `benchmarks/e1_producer.py` và bản sửa đợi high watermark sau `flush()`.

- **Đầu vào:** 100.000 sự kiện C3 thật lấy từ `data/sample/events_sample_100k.csv` (ngày 2019-11-01).
- **Cách đo:** 13 cấu hình × 3 lần = 39 lần, cả 39 lần đều `passed`.
- **Kiểm tra mỗi lần:** tạo topic riêng (6 partition, RF3, min.insync 2), đọc lại tới end offset và so khớp chính xác tập `event_id`.
- **Môi trường:** 1 máy Windows chạy Docker Desktop (VM 7,8 GB RAM), 3 broker KRaft. Các container Spark đã dừng trong lúc đo để không tranh CPU.

| File | Nội dung |
|---|---|
| `summary.md` / `summary.csv` / `summary.json` | Bảng kết quả E1: mean ± SD qua 3 lần mỗi cấu hình |
| `runs.csv`, `<case>-r<n>.json` | Từng lần đo, gồm lỗi nếu có |
| `producer.log` | Log JSON của producer: `e1_run`, `e1_case`, `e1_done` |
| `environment.json` | Phiên bản client, cấu hình producer gốc và SHA-256 dữ liệu vào |

## Đọc kết quả

Xem bảng đầy đủ trong [summary.md](summary.md).

- **Nén:** tỷ lệ nén trên log Kafka là none ≈ 0,95 (overhead batch), lz4 ≈ 2,7, zstd ≈ 4,4–4,75. Nén làm tăng thông lượng chứ không giảm: 28–32k ev/s so với 21–22k ev/s khi không nén. Cổ chai là mạng/đĩa của broker, không phải CPU nén.
- **acks:** chênh lệch thông lượng giữa `acks=1` và `acks=all` nhỏ hơn độ lệch chuẩn. Độ trễ ACK thì tăng rõ, ví dụ lz4: 22 → 147 ms trung bình. Vì vậy dự án giữ `acks=all` + idempotence: có thêm độ bền mà không mất đáng kể thông lượng.
- **linger.ms:** 100 ms cho thông lượng cao nhất (31,9k ev/s). Với 0 và 5 ms, batch nhỏ hơn nên thông lượng thấp hơn.
- **batch.size:** 16 KiB là quá nhỏ: 4,9k ev/s, ACK p95 khoảng 16 s vì hàng đợi dồn. Từ 64 KiB trở lên thì thông lượng đã bão hoà.
- **Collector API** (HTTP, lô 500): 6,2k ev/s với SD thấp, khoảng 1/4–1/5 đường producer trực tiếp. Phần chi phí thêm là HTTP + Pydantic. Tỷ lệ nén 2,92 vì Collector dùng cấu hình producer của chính nó.

**Giới hạn:** mỗi lần đo chỉ vài giây trên một máy dùng chung, nên SD lớn (30–50% ở vài cấu hình). Chỉ nên kết luận ở những chỗ chênh lệch vượt SD: nén ≫ không nén, batch 16 KiB ≪ còn lại, API ≪ producer trực tiếp. Không nên xếp hạng lz4 với zstd hay acks=1 với acks=all theo thông lượng.
