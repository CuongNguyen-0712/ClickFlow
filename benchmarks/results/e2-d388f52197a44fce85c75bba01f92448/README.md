# E2 — complete verified partition/worker matrix

[BIG-31](https://nguyenquoccuong07122004.atlassian.net/browse/BIG-31), run `d388f52197a44fce85c75bba01f92448`, measured 2026-12-08 UTC.

All **24/24** trials passed: 1/3/6/12 partitions × 1/2 Spark workers × 3 repetitions. Every trial uses the same finite 100,000-row sample from 2019-11-01, RF3/minimum ISR2, acks=all/LZ4/idempotence/Murmur2. Kafka and Delta each contain exactly the expected ID multiset, with zero missing/duplicate/unexpected IDs and final offset lag zero. The worker layout was restored to two workers after the final trial.

- Frozen host runner: `c1be4cab7b4f33a4c72be61c931a1af6a1865dc5`; shared benchmark parent: `4fcb0b3423545fc7f7628bb982d877c0539a27a1` ([PR19](https://github.com/CuongNguyen-0712/ClickFlow/pull/19)). Spark uses the explicit isolated Compose project and source mount from local integration `b540312` recorded in the surrounding verification work; each exact Spark command is preserved in the raw evidence.
- `summary.json`, `summary.csv`, `trials.csv`: direct runner output. Throughput is the finite valid-C3 Delta query, including stream startup and commits; JVM/session initialization and initial table creation occur before its clock. This is not a steady-state production quality/quarantine/dedup benchmark.
- `bronze-throughput.png` / `.svg`: mean ± sample standard deviation, three repetitions per configuration. Worker groups and partition counts ran in fixed order on one Docker host; these measurements do not establish a causal scaling law or full-month capacity.
- `full-evidence.tar.xz`: all 120 per-case result/manifest/Spark-command/driver-log/bronze-result files, preserved byte-for-byte. The archive was read back and all member SHA-256 hashes were checked against `raw-evidence-index.json`. Original raw directories remain local and are not duplicated as 99 MB of repository files.
- `ui/`: actual Spark master captures for one/two alive workers and the matching RUNNING app, plus an active streaming query capture. The index pins run/case/time and hashes. Startup NaN rate cells are state evidence only. A Grafana capture is still a TV4 coordination item; no dashboard image is fabricated.

Two earlier failed/interrupted attempts remain separate, explicitly excluded from this complete matrix. Neither their successful partial trials nor their failed deliveries enter the summary above.

Source CSV SHA-256: `69c353e85ddf091515a223cac0f172653700b7e2dce28c97b7cd8407fccdff8c`.

Expected ID multiset SHA-256: `052d7a18db95fbf05cd3e5426874f053b0bf7da3fc27056062e277d3b0fc8264`.

Archive SHA-256: `1771c4062967ce1a3b4d4d02c82de96717d3799f57f359b75ab6cf2dc0290711` (2487340 bytes; raw member bytes 98932549).
