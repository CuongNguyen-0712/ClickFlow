"""Producer outcomes are measured after Kafka callbacks, never enqueue alone."""
import json

import pytest
from prometheus_client import CollectorRegistry

from src.ingestion.producer import DeliveryError, EventProducer


class Message:
    def latency(self):
        return 0.015


class FakeKafka:
    def __init__(self, config):
        self.config = config
        self.messages = []
        self.queue_full = 0
        self.error = None
        self.pending = 0
        self.polls = []

    def produce(self, topic, value, key, on_delivery):
        if self.queue_full:
            self.queue_full -= 1
            raise BufferError("queue full")
        self.messages.append((topic, value, key, on_delivery))

    def poll(self, timeout=0):
        self.polls.append(timeout)
        return 0

    def flush(self, timeout):
        if not self.pending:
            for _, _, _, callback in self.messages:
                callback(self.error, Message())
            self.messages.clear()
        return self.pending


def config(**settings):
    return {"kafka": {"bootstrap_servers": "broker:9092", "topic": "events"},
            "producer": {"enable.idempotence": True, "acks": "all", "compression.type": "lz4",
                         "linger.ms": 20, "batch.size": 262144, **settings}}


def producer(settings=None, **kwargs):
    return EventProducer(config() if settings is None else settings,
                         producer_factory=FakeKafka, registry=CollectorRegistry(), **kwargs)


def test_acks_and_utf8_serialization_are_preserved_until_delivery():
    p = producer()
    event = {"user_id": 1234567890123456789, "brand": "Nhãn hàng", "price": 1}
    p.send(event)
    topic, payload, key, _ = p._p.messages[0]
    assert topic == "events" and key == b"1234567890123456789"
    assert json.loads(payload) == event
    assert p.delivered == 0 and p.sent == 1
    assert p.flush() == 0
    assert p.delivered == 1 and p.failed == 0
    assert p._p.config["enable.idempotence"] is True
    assert p._p.config["acks"] == "all"
    assert p.stats()["delivered"] == 1
    assert p.registry.get_sample_value("producer_delivery_latency_seconds_count") == 1


def test_raw_fault_injection_bytes_are_not_revalidated():
    p = producer()
    p.send_raw(b"not-json", 42)
    assert p._p.messages[0][1:3] == (b"not-json", b"42")


def test_queue_pressure_is_polled_and_retried_without_counting_twice():
    p = producer()
    p._p.queue_full = 1
    p.send({"user_id": 1})
    assert p.sent == 1 and len(p._p.messages) == 1
    assert any(t > 0 for t in p._p.polls)


def test_queue_pressure_has_a_deadline():
    p = producer(queue_timeout=0)
    p._p.queue_full = 1000
    with pytest.raises(TimeoutError, match="queue"):
        p.send({"user_id": 1})
    assert p.sent == 0
    assert p.registry.get_sample_value("producer_errors_total", {"stage": "enqueue"}) == 1


def test_flush_cannot_report_success_with_pending_messages():
    p = producer()
    p._p.pending = 2
    with pytest.raises(TimeoutError, match="2"):
        p.flush(0.1)


def test_permanent_delivery_failure_is_counted_and_raised():
    p = producer()
    p.send({"user_id": 1})
    p._p.error = "delivery failed"
    with pytest.raises(DeliveryError, match="delivery failed"):
        p.flush()
    assert p.failed == 1 and p.delivered == 0
    assert p.registry.get_sample_value("producer_errors_total", {"stage": "delivery"}) == 1


def test_conflicting_idempotence_configuration_fails_before_client_creation():
    with pytest.raises(ValueError, match="acks"):
        producer(config(acks="1"))
    experimental = producer(config(**{"acks": "1", "enable.idempotence": False}))
    assert experimental._p.config["acks"] == "1"


def test_nonfinite_json_values_are_rejected_before_enqueue():
    p = producer()
    with pytest.raises(ValueError):
        p.send({"user_id": 1, "price": float("nan")})
    assert p.sent == 0 and not p._p.messages


def test_partitioning_matches_java_and_aiokafka_user_keys():
    p = producer()
    assert p._p.config["partitioner"] == "murmur2_random"


def test_default_metrics_are_visible_to_the_default_registry_exporter():
    from prometheus_client import REGISTRY

    first = EventProducer(config(), producer_factory=FakeKafka)
    second = EventProducer(config(), producer_factory=FakeKafka)
    assert first.registry is REGISTRY and second.registry is REGISTRY
    before = REGISTRY.get_sample_value("producer_events_delivered_total")
    first.send({"user_id": 1})
    first.flush()
    assert REGISTRY.get_sample_value("producer_events_delivered_total") == before + 1
