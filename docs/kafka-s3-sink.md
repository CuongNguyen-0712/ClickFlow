# BIG-29 — Kafka Connect raw S3 Sink

Build/start the pinned worker and MinIO on the same Compose network, then run
`python run.py sink` (or `make sink`). The command validates plugin settings,
uses `PUT /connectors/raw-s3-sink/config` so repeat setup is idempotent, and
waits for the connector plus at least one assigned task to reach `RUNNING`.
A failed task, rejected configuration, HTTP error or bounded readiness timeout
returns a nonzero exit status instead of reporting a connector as ready.

```powershell
docker compose --env-file .env.example up -d --wait minio
docker compose --env-file .env.example up -d minio-init
docker compose --env-file .env.example up -d --build --wait kafka-connect
python run.py sink
python run.py sink
```

The `minio-init` service is a one-shot bucket creation job. Check that it exits
zero; target it without `up --wait` because that option expects a running or
healthy container when no included dependent marks it completed successfully.

The worker remains `confluentinc/cp-kafka-connect:7.7.1` with S3 Sink plugin
`10.5.13`. Worker configuration/offset/status topics explicitly use RF=3 and
the worker has a REST healthcheck. MinIO credentials come from the worker's
AWS environment variables; credentials are not embedded into connector JSON.
`LAKE_BUCKET` can override the configured bucket when registering from the host.
`KAFKA_CONNECT_URL` or `--connect-url` selects the REST endpoint; the worker-side
S3 endpoint remains `http://minio:9000` with path-style access.

The existing S3 contract is retained: JSON lines compressed with gzip in
`lake/raw/ecom.events.raw/dt=YYYY-MM-dd/hour=HH/`, partitioned by ingestion
wall clock in UTC. `raw/csv/` is a separate source-data prefix. Rotation is
scheduled every 60 seconds, so a small idle stream may take a rotation interval
to appear. Wall-clock partitioning/scheduled rotation are nondeterministic;
a successful smoke check does not establish exactly-once recovery semantics
for all connector crashes or application-level resubmissions.

## Live readback check

Run only in the coordinated test project with its sample credentials, a small
topic and no other producer. This command writes 300 synthetic C3 fixtures;
it does not replay Kaggle data. Credentials may instead be supplied through
`MINIO_ROOT_USER`/`MINIO_ROOT_PASSWORD`, and Kafka addresses through
`KAFKA_BOOTSTRAP_SERVERS`. The topic must already exist and be consumed by the
configured connector.

```powershell
python -m tests.integration.raw_sink_checks --output benchmarks/results/s3-sink-smoke.json
```

The harness checks acknowledged delivery, before/after Kafka offsets, real
gzip decompression, matching event IDs exactly once and the `dt`/`hour` object
layout. It bounds fixture count, source history, object count, decompressed
object size and rotation wait. The expected evidence is a JSON result file;
never infer successful persistence from connector state alone.

Measured on 8 December 2026: [readback evidence](../benchmarks/results/s3-sink-smoke-20261208.json) records 300 acknowledged fixtures, a Kafka offset delta of 300, 300 persisted raw rows, 300 distinct event IDs and zero duplicate fixture rows. The real objects use gzip JSON and ingestion-time dt/hour directories; the connector and both assigned tasks were RUNNING. Both initial and repeated sink registration succeeded.
