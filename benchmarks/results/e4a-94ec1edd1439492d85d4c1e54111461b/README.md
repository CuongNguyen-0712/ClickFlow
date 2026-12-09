# E4a — real single-broker outage

Runner checkout aa74d75 on 2026-12-08, isolated Compose project clickflow-tv2-20261208.
30,000 real sample events from 2019-11-01 were paced at 200 events/s. This is a finite sample,
not the full day/month and not a production quality-rule experiment.

- Docker stop returned at 09:21:48.682Z and Docker start returned at 09:23:49.469Z: the command window was 120.781s.
  The legacy actual_outage_seconds field is this command-window duration, not an exact measurement of process unavailability.
- 24,383 new events were submitted and their ACK callbacks served in the stopped phase before the blocking Docker start call.
- All 30,000 delivery callbacks succeeded. Kafka snapshot and isolated Delta read-back each contained exactly 30,000 expected IDs.
- Missing 0, duplicates 0, unexpected 0; expected/observed sorted-ID SHA256 values matched in both audits.
- All 6 partitions returned to ISR 3; first full-ISR metadata observation was 13.0s after Docker start returned.
- Final Spark query offset lag 0. Delta query throughput 190.15 rows/s includes the intentionally paced input and stream startup;
  it is not a maximum throughput measurement.

result-summary.json is the readable evidence. full-evidence.json.gz retains the full raw result,
cohort ID manifest, source/probe command and real Spark/broker logs; decode with Python gzip/json.
The source-file checksum identifies the tracked 100k input CSV, of which the first 30k matching records were used.

The Spark path is a benchmark-only valid-C3 -> C4 Delta table at
s3a://lake/benchmarks/ingestion/94ec1edd1439492d85d4c1e54111461b/bronze.
It preserves real Kafka partition/offset columns but does not execute production quality/quarantine/deduplication rules.
No production topic, production bronze table or shared checkpoint was changed.

Kafka UI video and frame UTC index are recorded separately from the actual browser.
The video is a time-lapse of real frames, not an assertion that the two-minute outage happened at playback speed.

[Real Kafka UI time-lapse, 4x playback](video/e4a-broker-failover.mp4)
shows 3 → 2 → 3 brokers. Each frame carries UTC; the [frame index](video/e4a-frame-index.json)
contains all 41 source image hashes and timeline mapping. [Original source PNGs and capture/encode scripts](video/e4a-source-frames.zip)
are retained for verification. Captured source window 09:21:31.917–09:24:51.896Z; encoded duration 51.2s.
