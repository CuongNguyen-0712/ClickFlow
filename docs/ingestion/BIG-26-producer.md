# BIG-26 — Event producer

`EventProducer` reads Kafka and producer settings from `configs/pipeline.yaml`. The default is idempotence, `acks=all`, LZ4, 20 ms linger and 256 KiB batches. Java-compatible `murmur2_random` partitioning matches aiokafka for the same UTF-8 user key; changing the partition count can still move that key. Set `KAFKA_BOOTSTRAP_SERVERS` for container endpoints. A full configuration dictionary can be passed to the constructor for isolated experiments; `acks=1` requires explicitly disabling idempotence.

```python
from prometheus_client import start_http_server
from src.ingestion.producer import EventProducer

producer = EventProducer()
server, thread = start_http_server(8003, registry=producer.registry)
try:
    producer.send(event)  # user_id is encoded as the UTF-8 Kafka key
    producer.flush(60)
finally:
    server.shutdown()
    thread.join()
```

`send()` encodes JSON as UTF-8 and rejects nonfinite numbers. The simulator's `send_raw(payload, key)` path deliberately accepts malformed fault-injection payloads. Both paths service callbacks while enqueueing. Queue pressure is retried only until the bounded queue deadline; permanent callbacks and a nonempty flush are failures. Call `flush()` at completion and propagate its exceptions.

Prometheus counters `producer_events_delivered_total` and `producer_errors_total{stage}` count actual acknowledgements and failures. `producer_delivery_latency_seconds` measures Kafka delivery latency. By default all producer instances share module-level collectors in the process default registry without duplicate registration. The simulator in PR #13 exports a separate parent registry: its existing sent/delivered/error snapshot metrics remain compatible, while the producer delivery histogram requires the explicit exporter shown above. Pass a separate `CollectorRegistry` to isolate a producer in tests or a dedicated exporter. The caller owns its HTTP exporter. `stats()`, `delivered`, `failed` and `_p.poll()` remain compatible with simulator PR #13.

Idempotence prevents duplicates caused by broker retries within one producer session. Restarting/replaying a CSV or retrying an HTTP request needs stable `event_id` values and downstream deduplication; this producer does not claim end-to-end exactly-once delivery.
