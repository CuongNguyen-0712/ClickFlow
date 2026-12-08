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


A just-created topic can be visible to AdminClient before a new producer has usable metadata. If `produce()` synchronously rejects a message with the nonfatal local `_UNKNOWN_TOPIC` code, the wrapper requests metadata using that same producer and retries only the rejected enqueue. Refresh/backoff uses the existing queue_timeout deadline; sent/byte counters increase only after successful enqueue. Authentication, other/fatal errors and delivery callback failures are not retried by this wrapper. A permanent unknown topic still fails at the deadline. This is not a generic KafkaException retry policy.

The scoped policy follows the [librdkafka 2.6 topic propagation documentation](https://github.com/confluentinc/librdkafka/blob/v2.6.0/INTRODUCTION.md#topic-metadata-propagation-for-newly-created-topics) and the [Python 2.6 enqueue error path](https://github.com/confluentinc/confluent-kafka-python/blob/v2.6.0/src/confluent_kafka/src/Producer.c#L278-L309).
