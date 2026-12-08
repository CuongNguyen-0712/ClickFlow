"""Kafka event producer with acknowledged delivery accounting and bounded backpressure."""
import json
import os
import time

from confluent_kafka import Producer
from prometheus_client import REGISTRY, Counter, Histogram

from src.common.config import load


def _metrics(registry):
    return (
        Counter("producer_events_delivered", "Events acknowledged by Kafka", registry=registry),
        Counter("producer_errors", "Producer failures", ["stage"], registry=registry),
        Histogram("producer_delivery_latency_seconds", "Time until Kafka delivery acknowledgement", registry=registry),
    )


_DEFAULT_METRICS = _metrics(REGISTRY)


class DeliveryError(RuntimeError):
    """At least one queued event permanently failed delivery."""


class EventProducer:
    """One instance per process; callbacks are served by poll() and flush().

    Idempotence covers broker retries in this producer session. Replaying a
    source event in a new session still needs downstream event_id deduplication.
    send_raw() intentionally permits corrupt records used by quality experiments.
    """

    def __init__(self, config=None, *, producer_factory=None, registry=None, queue_timeout=30.0):
        config = load() if config is None else config
        if queue_timeout < 0 or not queue_timeout < float("inf"):
            raise ValueError("queue_timeout must be finite and nonnegative")
        self.queue_timeout = queue_timeout
        self.topic = config["kafka"]["topic"]
        settings = dict(config["producer"])
        settings.setdefault("partitioner", "murmur2_random")
        settings["bootstrap.servers"] = os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS", config["kafka"]["bootstrap_servers"]
        )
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

    def send(self, event):
        payload = json.dumps(event, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        self.send_raw(payload, event["user_id"])

    def send_raw(self, payload, key):
        payload = payload.encode("utf-8") if isinstance(payload, str) else payload
        key = key if isinstance(key, bytes) else str(key).encode("utf-8")
        deadline = time.monotonic() + self.queue_timeout
        while True:
            try:
                self._p.produce(self.topic, value=payload, key=key, on_delivery=self._on_delivery)
                self.sent += 1
                self.bytes_sent += len(payload)
                self._p.poll(0)
                return
            except BufferError as exc:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self._errors.labels("enqueue").inc()
                    raise TimeoutError("Kafka producer queue remained full") from exc
                self._p.poll(min(0.1, remaining))
            except Exception:
                self._errors.labels("enqueue").inc()
                raise

    def _on_delivery(self, error, message):
        if error is not None:
            self.failed += 1
            self._first_error = self._first_error or str(error)
            self._errors.labels("delivery").inc()
            return
        self.delivered += 1
        self._delivered.inc()
        latency = message.latency()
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
