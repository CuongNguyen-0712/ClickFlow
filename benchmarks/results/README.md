# Benchmark results

| Thí nghiệm | Cohort | Số lần | Bảng và biểu đồ | Kiểm chứng |
|---|---|---:|---|---|
| E3 — 01/11/2026 | Mẫu thật100k/lần, trigger5/10/30s ×100/1000x | 18, mỗi cell3 | [Bảng](e3-3eb2dde82e154bf09283424977d28cf6/README.md), [latency](e3-3eb2dde82e154bf09283424977d28cf6/latency.png), [tradeoff](e3-3eb2dde82e154bf09283424977d28cf6/tradeoff.png) | [Audit1,8M dòng](e3-3eb2dde82e154bf09283424977d28cf6/independent-audit.json) |

[Phân tích E3](e3-3eb2dde82e154bf09283424977d28cf6/ANALYSIS.md) ghi rõ hai
pacing miss ở10s/100x, biến thiên giữa lần chạy và định nghĩa batch-start latency.
Giữ nguyên outlier; không coi configured speed là actual speed khi không đạt target.

## Bảng chung `ingestion_runs` (BIG-48)

Mỗi lần chạy thí nghiệm ghi **1 dòng** vào `ingestion_runs.csv`:
`recorded_at, experiment, config, run_id, events, throughput_eps, latency_p50_ms, latency_p95_ms, max_lag, artifact`.
Ô trống = không đo được (không phải 0). `make bench` kết thúc bằng
`python -m benchmarks.ingestion_runs summarize --plot`: trung bình theo
(experiment, config) vào `ingestion_runs_summary.csv`, cảnh báo cấu hình < 3 lần,
và vẽ `ingestion_runs_<exp>.png` cho báo cáo.

Cắm thí nghiệm mới, không tự viết phần ghi kết quả:

```python
from benchmarks.ingestion_runs import record_run
record_run("E2", {"partitions": 6, "workers": 4}, events=n, throughput_eps=eps,
           latency_p50_ms=p50, latency_p95_ms=p95, max_lag=lag, artifact=result_dir)
```

```bash
python -m benchmarks.ingestion_runs record --experiment E5 --config layout=zorder \
  --events 100000 --throughput 5400 --p95-ms 820 --artifact "$result_dir"
```

E1 đã ghi tự động (1 dòng/case). E2–E5 hiện ghi artifact riêng; TV phụ trách thêm một lệnh `record` ở cuối script.
