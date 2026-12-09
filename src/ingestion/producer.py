"""Kafka event producer with acknowledged delivery accounting and bounded backpressure."""
import json
import os
import time

from confluent_kafka import KafkaError, KafkaException, Producer
from prometheus_client import REGISTRY, Counter, Histogram

from src.common.config import load


def _metrics(registry):
    return (
        Counter("producer_events_delivered", "Events acknowledged by Kafka", registry=registry),
        Counter("producer_errors", "Producer failures", ["stage"], registry=registry),
        Histogram("producer_delivery_latency_seconds", "Time until Kafka delivery acknowledgement", registry=registry),
    )


_DEFAULT_METRICS = _metrics(REGISTRY)


def _unknown_metadata(error):
    return (isinstance(error, KafkaError) and not error.fatal()
            and not error.txn_requires_abort()
            and error.code() in (KafkaError._UNKNOWN_TOPIC, KafkaError.UNKNOWN_TOPIC_OR_PART))


class DeliveryError(RuntimeError):
    """At least one queued event permanently failed delivery."""


class EventProducer:
    """One instance per process; callbacks are served by poll() and flush().

    Idempotence covers broker retries in this producer session. Replaying a
    source event in a new session still needs downstream event_id deduplication.
    send_raw() intentionally permits corrupt records used by quality experiments.
    """

    def __init__(self, bootstrap_servers=None, topic=None, overrides=None, on_delivery=None, *, config=None, producer_factory=None, registry=None, queue_timeout=30.0):
        if isinstance(bootstrap_servers, dict) and config is None:
            config, bootstrap_servers = bootstrap_servers, None
        config = load() if config is None else config
        if queue_timeout < 0 or not queue_timeout < float("inf"):
            raise ValueError("queue_timeout must be finite and nonnegative")
        self.queue_timeout = queue_timeout
        self.last_error = None
        self._hook = on_delivery
        self.topic = topic or config["kafka"]["topic"]
        settings = dict(config["producer"])
        settings.setdefault("partitioner", "murmur2_random")
        settings["bootstrap.servers"] = bootstrap_servers or os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", config["kafka"]["bootstrap_servers"]
        )
        settings.update(overrides or {})
        if settings.get("enable.idempotence", False) and settings.get("acks", "all") not in ("all", -1, "-1"):
            raise ValueError("enable.idempotence requires acks=all")
        self._p = (Producer if producer_factory is None else producer_factory)(settings)
        self.registry = REGISTRY if registry is None else registry
        metrics = _DEFAULT_METRICS if registry is None else _metrics(registry)
        self._delivered, self._errors, self._latency = metrics
        self.sent = 0
        self.delivered = 0
        self.failed = 0
        self.bytes_sent = 0
        self.latency_sum = 0.0
        self._first_error = None

    def send(self, event, key=None):
        payload = json.dumps(event, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        self.send_raw(payload, event["user_id"] if key is None else key)

    def send_raw(self, payload, key):
        payload = payload.encode("utf-8") if isinstance(payload, str) else payload
        key = key if isinstance(key, bytes) else str(key).encode("utf-8")
        deadline = time.monotonic() + self.queue_timeout
        try:
            while True:
                try:
                    self._p.produce(self.topic, value=payload, key=key, on_delivery=self._on_delivery)
                except BufferError as exc:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError("Kafka producer queue remained full") from exc
                    self._p.poll(min(0.1, remaining))
                except KafkaException as exc:
                    error = exc.args[0] if exc.args else None
                    if not _unknown_metadata(error) or error.code() != KafkaError._UNKNOWN_TOPIC:
                        raise
                    # This synchronous rejection was not queued. Delivery callback
                    # failures are separate outcomes and are never re-enqueued here.
                    self._refresh_unknown_topic(deadline)
                else:
                    break
        except Exception:
            self._errors.labels("enqueue").inc()
            raise
        self.sent += 1
        self.bytes_sent += len(payload)
        self._p.poll(0)

    def _refresh_unknown_topic(self, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Kafka topic metadata remained unavailable")
        try:
            metadata = self._p.list_topics(topic=self.topic, timeout=remaining)
        except KafkaException as exc:
            error = exc.args[0] if exc.args else None
            if not _unknown_metadata(error):
                raise
        else:
            topic = metadata.topics.get(self.topic)
            if topic is not None:
                errors = [topic.error, *(part.error for part in topic.partitions.values())]
                for error in errors:
                    if error is not None and not _unknown_metadata(error):
                        raise KafkaException(error)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Kafka topic metadata remained unavailable")
        self._p.poll(min(0.1, remaining))
        if time.monotonic() >= deadline:
            raise TimeoutError("Kafka topic metadata remained unavailable")

    def _on_delivery(self, error, message):
        if self._hook is not None:
            self._hook(error, message)
        if error is not None:
            self.last_error = str(error)
            self.failed += 1
            self._first_error = self._first_error or str(error)
            self._errors.labels("delivery").inc()
            return
        self.delivered += 1
        self._delivered.inc()
        latency = message.latency() if message is not None else None
        if latency is not None:
            self.latency_sum += latency
            self._latency.observe(latency)

    def poll(self, timeout=0):
        return self._p.poll(timeout)

    def flush(self, timeout=60):
        """Wait for acknowledgements; pending or failed delivery raises, never succeeds."""
        pending = self._p.flush(timeout)
        if pending:
            self._errors.labels("flush_timeout").inc()
            raise TimeoutError(f"{pending} Kafka messages still pending after {timeout}s")
        if self.failed:
            raise DeliveryError(f"{self.failed} Kafka deliveries failed: {self._first_error}")
        return 0

    def stats(self):
        return {"sent": self.sent, "delivered": self.delivered, "failed": self.failed,
                "bytes_sent": self.bytes_sent, "delivery_latency_sum_s": self.latency_sum}
