# E6 data quality, 01–07/11/2019, seed 42 (BIG-49)

Run on 2026-12-12 (UTC+7) on one machine: Docker Desktop with 12 CPU and 7.5 GiB RAM, shared with another local stack. The code was branch `codex/BIG-49-e6-quality`, built on the main→develop sync (#33).

## Verdict

- **Data plane: 7/7 days correct.** In every day, bronze = source = unique `event_id`. Every injected corrupt record is in quarantine with the expected `error_reason`. Every injected duplicate `event_id` appears once in bronze. No quarantine row is unexplained, and none is outside a manifest.
- **Drop counter: 4/7 days exact.** On 05–07/11, `numDroppedDuplicateRows` from `StreamingQueryProgress` reported 84, 110 and 211 more drops than were injected. Those days had Spark executor loss and task/stage re-attempts. The Kafka input was exact (see below), so the extra drops are counted twice by the metric, not real records. `e6_quality.py` stays strict and marks those days `pass=False`.

| event_date | rows_source = bronze = unique ids | corrupt injected = quarantined | wrong reason | unexplained | dup injected | dup ids once in bronze | drops measured | late | strict pass |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| 2019-11-01 | 1,445,360 | 1,470 | 0 | 0 | 1,452 | 1,452 | 1,452 | 0 | True |
| 2019-11-02 | 1,555,538 | 1,528 | 0 | 0 | 1,504 | 1,504 | 1,504 | 0 | True |
| 2019-11-03 | 1,567,774 | 1,612 | 0 | 0 | 1,512 | 1,512 | 1,512 | 0 | True |
| 2019-11-04 | 1,793,128 | 1,825 | 0 | 0 | 1,770 | 1,770 | 1,770 | 0 | True |
| 2019-11-05 | 1,717,244 | 1,766 | 0 | 0 | 1,730 | 1,730 | **1,814** | 0 | False |
| 2019-11-06 | 1,694,821 | 1,637 | 0 | 0 | 1,735 | 1,735 | **1,845** | 0 | False |
| 2019-11-07 | 1,796,833 | 1,816 | 0 | 0 | 1,840 | 1,840 | **2,051** | 0 | False |
| **Total** | **11,570,698** | **11,654** | 0 | 0 | **11,543** | 11,543 | 11,948 | 0 | |

Fault mix in the 11,654 corrupt records, as `kind → expected error_reason`:

- `malformed_json → parse_error`: 1,698
- `negative_price → negative_price`: 1,688
- `null_product_id → missing_id`: 1,676
- `event_time_out_of_range → bad_event_time`: 1,658
- `unknown_event_type → bad_event_type`: 1,653
- `event_time_null → bad_event_time`: 1,644
- `null_user_id → missing_id`: 1,637

The rate is about 0.1% corrupt and 0.1% duplicate per day.

Null rate in bronze: `category_code` is 31.6–34.4% and `brand` is 13.4–14.9%. These nulls come from the source data. `user_session` and `price` are 0%. See `e6.json`.

## Why the extra drops are a metric double count

For each day, the drain logs were summed with the last report per `batch_id`:

- `input_rows` of `foreachBatch` is the stream after dedup. It equals `rows_source + corrupt_injected` exactly on all 7 days.
- `input_rows + drops` therefore equals source + corrupt + duplicates exactly on 01–04/11. On 05/06/07 it exceeds that total by exactly the extra drops.
- On every day, the simulator reports `delivered` = source + injected, with `failed` = 0.

The over-count follows task re-execution, counted in the drain logs:

| day | `Lost executor`/lost task | `FetchFailed` |
|---|---:|---:|
| 01–03 | 0 | 0 |
| 04 | 3 | 0 |
| 05 | 6 | 0 |
| 06 | 8 | 6 |
| 07 | 19 | 20 |

Day 04 had executor loss but no over-count, so loss alone does not always inflate the counter. The consequence for `make verify`: the audit equation uses this counter, so under executor loss it can show `match=false` even when the data is correct.

## Incidents during the run (all resumed from the same checkpoint)

1. **06/11, batch 95:** `AWSBadRequestException 400` on `getFileStatus .../quarantine/events/_delta_log`, a transient MinIO error. The resume re-ran batch 95: bronze inserted 0 and 99,783 rows were ignored as already present. The insert-only MERGE was idempotent.
2. **06/11, batch 100:** the MERGE inserted 199,622 rows. That is more than the valid rows counted earlier in the same callback, so `ignored` became negative. `prometheus_client` raised `ValueError: Counters can only be incremented by non-negative amounts.` and the query stopped. Bronze has no duplicates afterwards (rows = unique ids). This is an open bug in `stream_sink.py`: the batch should be counted once, not recomputed.
3. **07/11:** Docker Desktop restarted at about 19:33. Kafka came back with its data, and MinIO and Spark were started again. The drain resumed after batch 120.

`drain_counters` counts each `batch_id` once, keeping the last report. This stops a batch re-run after a crash from being counted twice.

## Reproduce

Use a fresh isolated namespace in the config: lake paths and checkpoint under `s3a://lake/e6-<date>/`, and `max_offsets_per_trigger: 100000`. Then run:

```bash
DAYS=2019-11-01..2019-11-07 CONFIG=data/e6/pipeline-e6.yaml bash benchmarks/e6_quality.sh
```

For each day, the script replays with `--faults --speed 0 --max-rate 15000`, drains with `--available-now`, then runs `src/monitoring/e6_quality.py`. The exit code is 0 only when every day passes strictly.

## Files

- `e6.csv`, `e6.json`: checker output.
- `manifests/faults_<day>_seed42.json`: injected `event_id`s and their expected reasons.
- `logs/replay-<day>.log`: full simulator logs.
- `logs/drain-<day>.log`: JSON event lines, resume markers and exception lines only.
- `logs/check.log`: checker log.
- `run.log`: progress log.
- `pipeline-e6.yaml`: the config used.
