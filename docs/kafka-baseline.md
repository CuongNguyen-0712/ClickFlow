# BIG-24 — Native Kafka baseline

Run the pinned Kafka tool independently of Python serialization, HTTP, Spark
and Delta. Use a running three-broker Compose project:

```powershell
python -m benchmarks.kafka_baseline --project ecom
```

Defaults are three repetitions of 1,000,000 synthetic 400-byte records,
six partitions, RF=3, `min.insync.replicas=2`, `acks=all`, idempotence, LZ4,
`linger.ms=20`, `batch.size=262144`. The 400-byte size approximates a twelve-field
C3 event; the performance tool generates bytes, not valid C3 JSON. Compression
behavior therefore differs from the structured JSON measured by E1.

Each invocation creates a unique experiment topic and a new result directory.
It neither deletes nor reconfigures an existing ingestion topic. A topic-name
collision fails. Raw stdout/stderr are preserved; only a complete final
summary with the expected acknowledged record count is accepted. Native
command failures/timeouts exit one and leave their logs for diagnosis.
`--records`, `--record-size`, `--runs`, `--timeout` and `--output` are explicit
controls. Execute the command on the Docker host, not inside a container.

## Measured local result — 8 December 2026

Source: [summary.json](../benchmarks/results/kafka-baseline-20261208/summary.json),
with the exact command arrays and [raw run logs](../benchmarks/results/kafka-baseline-20261208/).
Kafka `apache/kafka:3.8.1`; Docker Engine 29.9.3, 12 CPUs and 8,182,251,520 bytes
of Docker memory. No Spark build or benchmark ran during the timed window.
The topic was newly created in the dedicated `clickflow-tv2-20261208` project.

| Run | Acknowledged records | Records/s | Tool MB/sec | Mean latency ms | p95 ms | Max ms |
|---|---:|---:|---:|---:|---:|---:|
| 1 (cold) | 1,000,000 | 159,464.20 | 60.83 | 150.47 | 286 | 652 |
| 2 | 1,000,000 | 193,498.45 | 73.81 | 20.55 | 58 | 542 |
| 3 | 1,000,000 | 181,192.24 | 69.12 | 25.26 | 71 | 502 |

These are one host's raw producer results. The first run includes cold-start
and cache effects. Tool MB/sec is retained exactly as reported; it measures
payload throughput, not compressed wire bandwidth. Compare E1 only with the
same record count, size, cluster, producer controls and warmup policy. No
end-to-end bronze throughput or cross-machine performance is inferred here.
The native run preceded the reusable wrapper; the recorded commands and raw
logs are the measurement provenance, and the wrapper reproduces those controls.
