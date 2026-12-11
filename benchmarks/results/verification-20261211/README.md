# make verify 01/11/2019: PASS (BIG-46, BIG-47 evidence)

Run on 2026-12-11 (UTC+7) on one machine, with Docker Desktop at 12 CPU and 7.5 GiB RAM shared with another local stack. Branch: `develop` + PR #26 + #27 + #28 merged locally.

## Result

| event_date | rows_source | rows_bronze | rows_quarantine | duplicates_dropped | match |
|---|---:|---:|---:|---:|---|
| 2019-11-01 | 1,445,360 | 1,445,360 | 0 | 0 | **true** |

`reconcile.py` exit 0. Files: `verify-2019-11-01.csv`, `verify-2019-11-01.json` (all 9 queries), `verify-driver.log`.

## How it was produced

1. `python run.py up` (core + monitoring). Grafana was published on host port 3300 through a local compose override, because host port 3000 was already in use.
2. **Isolated lake namespace** `s3a://lake/verify-20261211/` (bronze, quarantine and checkpoint), set in `pipeline-20261211.yaml`. The main `lake/bronze/events` table and checkpoint hold an earlier run (09/12) whose Kafka offsets no longer exist, so they were left untouched.
3. `python run.py topics`, then `python -m src.sources.simulator --day 2019-11-01 --speed 0 --max-rate 5000`. Sent and delivered were both **1,445,360**, with 0 failed and 0 out of order (`replay-20261211.log`).
4. `stream_to_bronze.py --config .../pipeline-20261211.yaml` (`stream-20261211.log`). The driver died after batch 1 when Docker ran out of memory (`OSError: [Errno 12] Cannot allocate memory`, then `UnknownHostException: kafka-1`).
5. Collector API, Kafka UI and Connect were stopped, `max_offsets_per_trigger` was lowered to 100,000, and the run resumed from the same checkpoint with `--available-now` (`drain-20261211.log`, exit 0).
6. Audit manifest `audit-2019-11-01.json` is the sum of the `stream_batch_committed` and `dedup_progress` lines across both driver logs, batches 1–12 of one checkpoint: input 1,445,360 = bronze 1,445,360, quarantine 0, stateful drops 0, late 0, durable duplicates 0.
7. `reconcile.py --day 2019-11-01 --bronze-path/--quarantine-path <isolated> --audit-manifest ...`, the same script that `make verify` runs. Explicit paths were needed because `make verify` reads the main lake paths from `configs/pipeline.yaml`.

## Grafana "Ingestion health"

- `grafana-during-replay.jpg`: events/s into Kafka at about 5,000 ev/s, 3 brokers alive.
- `grafana-ingestion-health-75m.jpg`: full window. Bronze ingest restarts after the OOM gap (about 21:05–21:25), and the scrape status panel shows the driver dropping out.
- "Consumer lag" panel is empty. Kafka Connect was stopped and Spark does not commit a consumer group, as the panel description says.
- "ACK p50/p95" panel is empty. The replay used producer mode; Collector metrics appear only with `MODE=http`.

## Not representative

`ingestion_latency` p50/p95 = 1,451.5 s / 1,830.1 s (`produced_at` → `ingested_at`). This includes the OOM crash and the delayed drain, so it is **not an E3 latency result**.
