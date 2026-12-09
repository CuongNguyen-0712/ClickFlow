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


class ColdMetadataKafka(FakeKafka):
    rejections = 1

    def __init__(self, config):
        super().__init__(config)
        self.attempts = []
        self.metadata_requests = []
        self.remaining_rejections = self.rejections

    def produce(self, topic, value, key, on_delivery):
        from confluent_kafka import KafkaError, KafkaException

        self.attempts.append((topic, value, key))
        if self.remaining_rejections:
            self.remaining_rejections -= 1
            raise KafkaException(KafkaError(KafkaError._UNKNOWN_TOPIC))
        return super().produce(topic, value, key, on_delivery)

    def list_topics(self, topic, timeout):
        from types import SimpleNamespace

        self.metadata_requests.append((topic, timeout))
        return SimpleNamespace(topics={topic: SimpleNamespace(error=None, partitions={
            0: SimpleNamespace(error=None, leader=1)})})


def test_synchronous_unknown_topic_is_refreshed_and_counted_only_after_enqueue():
    p = EventProducer(config(), producer_factory=ColdMetadataKafka, registry=CollectorRegistry())
    event = {"user_id": 1234567890123456789, "brand": "Nhãn hàng", "price": 1}
    p.send(event)
    assert len(p._p.attempts) == 2 and p._p.attempts[0] == p._p.attempts[1]
    assert len(p._p.metadata_requests) == 1 and p._p.metadata_requests[0][0] == "events"
    assert len(p._p.messages) == 1
    assert p.sent == 1 and p.bytes_sent == len(p._p.messages[0][1])
    assert p.delivered == p.failed == 0
    p.flush()
    assert p.delivered == 1 and p.failed == 0
    assert p.registry.get_sample_value("producer_delivery_latency_seconds_count") == 1


def test_permanently_unknown_topic_uses_the_original_queue_deadline(monkeypatch):
    from types import SimpleNamespace
    from src.ingestion import producer as module

    clock = [0.0]
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: clock[0]))

    class Missing(ColdMetadataKafka):
        rejections = 1000
        def poll(self, timeout=0):
            clock[0] += timeout
            return super().poll(timeout)

    p = EventProducer(config(), producer_factory=Missing, registry=CollectorRegistry(), queue_timeout=.25)
    with pytest.raises(TimeoutError, match="metadata"):
        p.send({"user_id": 1})
    assert clock[0] <= .25
    assert all(0 < timeout <= .25 for _, timeout in p._p.metadata_requests)
    assert p.sent == p.bytes_sent == p.delivered == p.failed == 0
    assert not p._p.messages
    assert p.registry.get_sample_value("producer_errors_total", {"stage": "enqueue"}) == 1


@pytest.mark.parametrize("code,fatal", [
    ("TOPIC_AUTHORIZATION_FAILED", False), ("MSG_SIZE_TOO_LARGE", False),
    ("_UNKNOWN_PARTITION", False), ("UNKNOWN_TOPIC_OR_PART", False), ("_UNKNOWN_TOPIC", True),
])
def test_nonwhitelisted_or_fatal_enqueue_error_is_never_retried(code, fatal):
    from confluent_kafka import KafkaError, KafkaException

    class Fatal(ColdMetadataKafka):
        def produce(self, topic, value, key, on_delivery):
            self.attempts.append((topic, value, key))
            raise KafkaException(KafkaError(getattr(KafkaError, code), "permanent failure", fatal))

    p = EventProducer(config(), producer_factory=Fatal, registry=CollectorRegistry())
    with pytest.raises(KafkaException) as caught:
        p.send({"user_id": 1})
    assert caught.value.args[0].code() == getattr(KafkaError, code)
    assert caught.value.args[0].fatal() == fatal
    assert len(p._p.attempts) == 1 and not p._p.metadata_requests
    assert p.sent == p.bytes_sent == 0


def test_metadata_authorization_failure_is_visible_without_enqueue_retry():
    from confluent_kafka import KafkaError, KafkaException
    from types import SimpleNamespace

    class Forbidden(ColdMetadataKafka):
        def list_topics(self, topic, timeout):
            self.metadata_requests.append((topic, timeout))
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED), partitions={})})

    p = EventProducer(config(), producer_factory=Forbidden, registry=CollectorRegistry())
    with pytest.raises(KafkaException) as caught:
        p.send({"user_id": 1})
    assert caught.value.args[0].code() == KafkaError.TOPIC_AUTHORIZATION_FAILED
    assert len(p._p.attempts) == 1
    assert p.sent == p.bytes_sent == 0


def test_unknown_topic_delivery_callback_is_not_reenqueued():
    from confluent_kafka import KafkaError

    p = producer()
    p.send({"user_id": 1})
    p._p.error = KafkaError(KafkaError._UNKNOWN_TOPIC)
    with pytest.raises(DeliveryError):
        p.flush()
    assert p.sent == 1 and p.failed == 1 and p.delivered == 0
    assert not p._p.messages


@pytest.mark.parametrize("mode", ["exception", "response"])
def test_only_unknown_topic_metadata_readiness_states_are_tolerated(mode):
    from confluent_kafka import KafkaError, KafkaException
    from types import SimpleNamespace

    class StillPropagating(ColdMetadataKafka):
        def list_topics(self, topic, timeout):
            self.metadata_requests.append((topic, timeout))
            if mode == "exception":
                raise KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
            return SimpleNamespace(topics={topic: SimpleNamespace(
                error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART), partitions={})})

    p = EventProducer(config(), producer_factory=StillPropagating, registry=CollectorRegistry())
    p.send({"user_id": 1})
    assert len(p._p.attempts) == 2 and p.sent == 1
    p.flush()
    assert p.delivered == 1 and p.failed == 0


def test_unknown_topic_with_no_queue_budget_does_not_start_metadata_request():
    p = EventProducer(config(), producer_factory=ColdMetadataKafka,
                      registry=CollectorRegistry(), queue_timeout=0)
    with pytest.raises(TimeoutError, match="metadata"):
        p.send({"user_id": 1})
    assert len(p._p.attempts) == 1 and not p._p.metadata_requests
    assert p.sent == p.bytes_sent == 0
