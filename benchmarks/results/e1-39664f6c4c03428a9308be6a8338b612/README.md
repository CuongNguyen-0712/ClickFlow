# E1: preliminary application-producer measurements

Measured on 2026-12-08 with integration checkout b3ef1de and harness 3cb806a; engine EventProducer (BIG-26).
Each of six cases used 100,000 real CSV sample rows from 2019-11-01 and a new RF3/min-ISR2 topic.
All 600,000 acknowledged messages were independently read back to saved Kafka end offsets; each ID multiset matched exactly.

| Compression | ACKs | Idempotent | Records/s | MiB/s | Mean ACK latency (ms) |
|---|---|---|---:|---:|---:|
| lz4 | 1 | False | 45369.9 | 16.371 | 13.486 |
| lz4 | all | True | 42206.3 | 15.229 | 538.040 |
| none | 1 | False | 31872.4 | 11.501 | 20.326 |
| none | all | True | 33902.3 | 12.233 | 260.962 |
| zstd | 1 | False | 35379.8 | 12.766 | 18.216 |
| zstd | all | True | 42914.7 | 15.485 | 15.668 |

Source SHA256: 69c353e85ddf091515a223cac0f172653700b7e2dce28c97b7cd8407fccdff8c

Decision: retain pipeline.yaml defaults enable.idempotence=true, acks=all, compression.type=lz4, linger.ms=20, batch.size=262144.
The lz4 durable pilot achieved about42.2k records/s. The fastest durable single pilot (zstd,42.9k/s) was only about1.7% higher;
one preliminary pass per configuration does not establish a statistically reliable improvement that warrants changing the shared default.
The automated summary reports its observed maximum as a candidate, not a production setting change.

These are finite-sample client-wrapper measurements, not full-day replay, Collector throughput, bronze throughput or a steady-state capacity result.
Acknowledgement latency is native librdkafka latency reported by EventProducer; p95 is unavailable. Initialization and background cluster effects vary across cases.
The six-case pilot and exact identity audits are complete; the larger E1 campaign remains TV1 scope as specified by BIG-27.

All core services were running during E1. runtime-context.json was captured immediately afterward, before optional Connect/UI were paused for later Spark trials.
Subsequent timeout/pacing/remote-cleanup fixes protect abnormal boundaries; the measurements used finite300s deadlines and completed each send/flush in under4s.
