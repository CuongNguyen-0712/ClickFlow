# Nạp mức Demo — 01–07/11/2019 qua toàn pipeline

Chạy ngày 11/12/2026 (UTC) trên nhánh `feat/demo-week-e1` (tách từ `develop` `5214a43`, code pipeline không đổi).
Máy dev: Windows, 8 luồng, Docker Desktop (WSL2, 7,8 GB RAM cho VM), 3 broker Kafka KRaft, MinIO, Spark 1 master + 2 worker.

## Kết quả: `verify` khớp cả 7 ngày

`reconcile.py` (`make verify`) cho từng ngày, kèm audit manifest:

| event_date | rows_source | rows_bronze | rows_quarantine | duplicates_dropped | match |
|---|---:|---:|---:|---:|---|
| 2019-11-01 | 1,445,360 | 1,445,360 | 0 | 0 | true |
| 2019-11-02 | 1,555,538 | 1,555,538 | 0 | 0 | true |
| 2019-11-03 | 1,567,774 | 1,567,774 | 0 | 0 | true |
| 2019-11-04 | 1,793,128 | 1,793,128 | 0 | 0 | true |
| 2019-11-05 | 1,717,244 | 1,717,244 | 0 | 0 | true |
| 2019-11-06 | 1,694,821 | 1,694,821 | 0 | 0 | true |
| 2019-11-07 | 1,796,833 | 1,796,833 | 0 | 0 | true |
| **Tổng** | **11,570,698** | **11,570,698** | **0** | **0** | **7/7** |

Mỗi báo cáo `verify-<day>.json` còn có: `evidence_complete=true`, không có `event_id` trùng trong ngày,
`late_records_dropped = durable_duplicates_ignored = 0`, không có dòng nguồn/quarantine chưa xác định ngày, và
EXPLAIN cho thấy partition pruning theo `event_date`.

## Cách chạy

1. `python run.py up-stream`, `python run.py topics` (topic `ecom.events.raw` 6 partition RF3). Lake sạch: chưa có
   bảng bronze/quarantine hay checkpoint; topic rỗng.
2. `python run.py stream` (Kafka → bronze/quarantine, continuous, `max_offsets_per_trigger` 500k).
3. Simulator phát **tuần tự theo event_time**, 1 tiến trình, không chèn lỗi:
   `python -m src.sources.simulator --day 2019-11-01..2019-11-07 --speed 1000 --workers 1 --no-faults --file <2019-Nov.csv local>`.
   Không phát song song nhiều ngày: watermark 1 giờ sẽ nhảy theo ngày mới nhất và loại sự kiện các ngày trước là late.
   Đọc CSV local cùng tên file nên `event_id` trùng khớp với bản trên MinIO mà `reconcile` đọc.
4. Spark xử lý hết offsets (xem sự cố bên dưới), rồi `python -m benchmarks.demo_audit` dựng audit manifest từ log
   của các driver, và `reconcile.py --day <d> --audit-manifest ... --report ...` cho từng ngày.

## Simulator

`simulator.log`: 7/7 ngày `ok`, gửi và được broker xác nhận **11,570,698 / 11,570,698**, 0 lỗi, `out_of_order = 0`,
647 s (×1000: một ngày event-time ≈ 86 s). Ngày 01–06 đạt ×999,9–1000,1 (lệch ≤ 0,01%). **Ngày 07 chỉ đạt ×900
(−10%, ngoài ±5%)** vì lúc đó Spark xử lý backlog cùng máy và tranh CPU với simulator; sự kiện vẫn gửi đủ, đúng thứ tự.

## Spark và sự cố hết RAM

- Driver 1 (`stream-driver.log`, batch 0–17): ghi 8,004,563 dòng, khoảng 2,5–4k dòng/s, batch 500k mất 120–200 s.
- Từ 14:22 UTC VM Docker cạn RAM (swap đầy; executor báo `OSError: [Errno 12] Cannot allocate memory`, Spark chạy
  lại task đó), ít phút sau Docker khởi động lại mọi container. Kafka còn đủ 11,570,698 offset; bronze và checkpoint nằm trên volume MinIO.
- Driver 2 (`stream-driver-2-drain.log`): chạy lại cùng checkpoint (cùng `query_id`, binding hợp lệ) ở chế độ drain
  (`--available-now`) với `max_offsets_per_trigger = 100000` (`stream-pipeline-drain.yaml`; tham số này không thuộc
  binding của checkpoint) để giảm RAM. Batch 18 chạy lại đúng dải offset 500k mà driver 1 đã lên kế hoạch; batch 19–49
  mỗi batch ≤ 100k. Driver 2 ghi 3,566,135 dòng, khoảng 1,1–2,2k dòng/s, không lỗi task.
- Batch dở lúc sập chưa commit vào Delta: `duplicates_ignored = 0` ở driver 2, tức không có dòng nào bị ghi lại.

## Audit manifest

`audit-manifest.json` do `benchmarks/demo_audit.py` dựng: cộng mọi dòng `stream_batch_committed` và `dedup_progress`
của cả hai driver (counter Prometheus reset khi restart). Tổng 49 batch: bronze 11,570,698, quarantine 0, bản trùng bị
loại 0, late 0, durable duplicates ignored 0, conflicts 0; bronze + quarantine + drops = số message đã gửi. Counter
drop là toàn cục, không theo ngày; script chỉ ghi 0 cho từng ngày khi tổng toàn bộ bằng 0, ngược lại thì báo lỗi.

## Độ trễ trong báo cáo verify

`ingestion_latency` (produced_at → ingested_at) p50 từ 249 s (01/11) đến 5,814 s (07/11). Đây là **độ trễ do backlog**
(Spark chậm hơn tốc độ phát ×1000, thêm khoảng nghỉ do sự cố), không phải độ trễ end-to-end ở tải bình thường; E3 mới đo
độ trễ đó.

## Hạn chế

- Spark trên máy dev là nút cổ chai: ×1000 phát nhanh hơn Spark ghi khoảng 4–8 lần, nên dữ liệu dồn trong Kafka.
- RAM VM Docker 7,8 GB không đủ cho batch 500k khi bảng bronze đã lớn; nên dùng `max_offsets_per_trigger` ≤ 100k
  hoặc tăng RAM cho WSL khi nạp mức Full.
- Không chèn lỗi (E6 kiểm quarantine/dedup riêng).

## File

| File | Nội dung |
|---|---|
| `reconcile.csv` | 7 dòng kết quả, đúng 6 cột của `make verify` |
| `verify-<day>.json`, `verify-<day>.log` | báo cáo đầy đủ của `reconcile.py` (9 query, EXPLAIN) và log driver |
| `audit-manifest.json` | manifest truyền cho `--audit-manifest`, kèm bằng chứng tổng hợp |
| `simulator.log` | log JSON của simulator: progress, done từng ngày, summary |
| `stream-driver.log`, `stream-driver-2-drain.log` | log hai lần chạy driver Kafka → Delta |
| `stream-pipeline-drain.yaml` | cấu hình dùng cho lần chạy drain |
