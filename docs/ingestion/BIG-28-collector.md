# BIG-28 — Collector API (C2)

Run `python -m uvicorn src.ingestion.collector_api.main:app --host 0.0.0.0 --port 8000`, or build the existing collector Docker service. Host tools use `requirements.txt`; the API image installs the six pinned runtime packages from `docker/collector/requirements.txt`, including the aiokafka LZ4 extra. Source-analysis packages are outside this runtime dependency set.

`POST /events` accepts a UTF-8 JSON array of 1–500 C3 events, capped at 8 MiB per request. Every event includes all 12 fields, with explicit null permitted for category_code, brand and user_session. IDs retain signed 64-bit precision; the API rejects coercible strings, booleans in integer fields, invalid timestamps/UUIDs, extra fields and nonfinite prices.

- **400** returns `{errors:[{index, field, message}]}` and sends no event. Index -1 describes an invalid JSON document or batch shape. All events are validated before opening a Kafka connection.
- **202** returns `{accepted:N}` after every enqueued record has been acknowledged. Messages use UTF-8 user_id keys, aiokafka's default Java-compatible partitioner, LZ4, idempotence and acks=all. Enqueue order is preserved while acknowledgements are awaited together, allowing producer batching.
- **503** means full acknowledgement was unavailable before the deadline. Some events may already be in Kafka or may arrive later. Retry with stable event_id values and downstream deduplication. Full-batch validation is atomic; Kafka delivery is not a transaction.

`GET /health` is process liveness and does not require a working broker. Kafka is connected lazily on a valid request and a failed connection can be retried. `GET /metrics` exposes collector_requests_total by response status, collector_events_delivered_total for individual acknowledged events (including partial outcomes), and collector_batch_delivery_seconds.

The default delivery deadline is 30 seconds, configurable through collector.delivery_timeout_seconds in the existing pipeline configuration. Connect/shutdown waits are bounded. KAFKA_BOOTSTRAP_SERVERS overrides host endpoints for containers. The application owns and closes its shared producer at shutdown.

Validation: `python -m pytest -q tests/test_collector_api.py` exercises the HTTP application against a controllable fake Kafka boundary. A successful mock-boundary run is separate from live Kafka throughput and failover measurements.


The scoped image built successfully and a real three-broker smoke verified three direct producer events plus three HTTP events, exact bigint/UTF-8 payloads and user keys, matching partitions across both clients, zero writes for invalid batches, and a Collector delivered metric delta of three. Reproducible harness and JSON evidence are in BIG-58 PR20.
