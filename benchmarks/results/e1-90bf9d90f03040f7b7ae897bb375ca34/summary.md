# E1 — producer throughput (2026-12-11T16:19:18.056Z)

100,000 real C3 events from events_sample_100k.csv (2019-11-01), 3 repetitions per case, new isolated topic per repetition (6 partitions, RF3, min.insync 2); every repetition read back to its end offsets with an exact event-ID multiset match.

Baseline: lz4, acks=all (idempotent), linger.ms=20, batch.size=256 KiB (configs/pipeline.yaml). Compression ratio = payload bytes / Kafka log bytes of one replica. Latency = produce() to acknowledgement while the producer is saturated (includes queueing); end-to-end latency is E3.

| Group | Case | records/s (mean ± SD) | MiB/s | Compression ratio | ACK latency mean / p95 (ms) | Passed |
|---|---|---:|---:|---:|---:|---:|
| compression_acks | none-acks1 | 21,921 ± 11,422 | 7.9 | 0.95 | 370 / 2,487 | 3/3 |
| compression_acks | none-acksall | 20,819 ± 8,122 | 7.5 | 0.95 | 780 / 1,699 | 3/3 |
| compression_acks | lz4-acks1 | 27,931 ± 3,961 | 10.1 | 2.64 | 22 / 69 | 3/3 |
| compression_acks | lz4-acksall | 28,685 ± 12,322 | 10.4 | 2.70 | 147 / 662 | 3/3 |
| compression_acks | zstd-acks1 | 32,398 ± 8,349 | 11.7 | 4.42 | 20 / 50 | 3/3 |
| compression_acks | zstd-acksall | 29,863 ± 10,671 | 10.8 | 4.75 | 157 / 482 | 3/3 |
| linger | lz4-acksall-linger0 | 20,168 ± 6,397 | 7.3 | 2.66 | 526 / 1,696 | 3/3 |
| linger | lz4-acksall-linger5 | 16,526 ± 6,007 | 6.0 | 2.68 | 278 / 965 | 3/3 |
| linger | lz4-acksall-linger100 | 31,860 ± 8,408 | 11.5 | 2.79 | 209 / 764 | 3/3 |
| batch | lz4-acksall-batch16k | 4,885 ± 2,755 | 1.8 | 2.38 | 9,223 / 16,042 | 3/3 |
| batch | lz4-acksall-batch64k | 25,144 ± 8,609 | 9.1 | 2.72 | 420 / 893 | 3/3 |
| batch | lz4-acksall-batch1024k | 22,200 ± 3,853 | 8.0 | 2.66 | 143 / 792 | 3/3 |
| api | api-batch500 | 6,221 ± 496 | 2.2 | 2.92 | – | 3/3 |
