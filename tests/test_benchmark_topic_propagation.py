from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from benchmarks import ingestion_common as common
from tests.test_ingestion_benchmark_common import FakeProducer

TOPIC = "clickflow.bench.unit.fresh"
EVENT = {"event_id": "one", "user_id": 42}


def metadata(topic, *, count=1, error=None, partition_error=None):
    return SimpleNamespace(topics={topic: SimpleNamespace(error=error, partitions={
        index: SimpleNamespace(leader=1, error=partition_error) for index in range(count)})})


class MetadataProducer(FakeProducer):
    def __init__(self, config):
        super().__init__(config)
        self.metadata_calls = 0
        self.attempts = []

    def list_topics(self, topic, timeout):
        self.metadata_calls += 1
        assert timeout > 0
        return metadata(topic)

    def produce(self, topic, value, key, on_delivery):
        self.attempts.append((value, key, on_delivery))
        super().produce(topic, value, key, on_delivery)


def test_new_producer_refreshes_its_own_metadata_and_retries_only_rejected_message():
    instances = []
    class NewlyCreated(MetadataProducer):
        def list_topics(self, topic, timeout):
            self.metadata_calls += 1
            return metadata(topic, error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)) if self.metadata_calls == 1 else metadata(topic)

        def produce(self, topic, value, key, on_delivery):
            self.attempts.append((value, key, on_delivery))
            if len(self.attempts) == 1:
                raise KafkaException(KafkaError(KafkaError._UNKNOWN_TOPIC, "not queued"))
            FakeProducer.produce(self, topic, value, key, on_delivery)

    def factory(config):
        instance = NewlyCreated(config)
        instances.append(instance)
        return instance

    result = common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"},
                            producer_factory=factory)
    producer = instances[0]
    assert len(producer.sent) == result["delivered"] == 1
    assert producer.attempts[0] == producer.attempts[1]
    assert result["bytes"] == len(producer.sent[0][1])
    assert result["enqueue_unknown_topic_retries"] == 1
    assert producer.metadata_calls >= 2


def test_permanent_sync_unknown_topic_is_bounded_by_original_deadline(monkeypatch):
    clock = [1.0]
    monkeypatch.setattr(common.time, "perf_counter", lambda: clock[0])
    class NeverReady(MetadataProducer):
        def poll(self, timeout):
            clock[0] += max(timeout, .001)
        def produce(self, *args, **kwargs):
            raise KafkaException(KafkaError(KafkaError._UNKNOWN_TOPIC))
    with pytest.raises(TimeoutError):
        common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"}, timeout=.25,
                       expected_partitions=1, producer_factory=NeverReady)
    assert clock[0] <= 1.251


@pytest.mark.parametrize("error", [
    KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED),
    KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART),
    KafkaError(KafkaError._UNKNOWN_TOPIC, "fatal", fatal=True),
    KafkaError(KafkaError._UNKNOWN_TOPIC, "abort", txn_requires_abort=True),
])
def test_other_sync_errors_are_not_retried(error):
    instances = []
    class Rejected(MetadataProducer):
        def produce(self, *args, **kwargs):
            self.attempts.append(args)
            raise KafkaException(error)
    def factory(config):
        instance = Rejected(config)
        instances.append(instance)
        return instance
    with pytest.raises(KafkaException):
        common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"},
                       expected_partitions=1, producer_factory=factory)
    assert len(instances[0].attempts) == 1
    assert instances[0].sent == []


def test_delivery_callback_unknown_topic_is_not_replayed():
    instances = []
    class CallbackFailure(MetadataProducer):
        def flush(self, timeout):
            for callback in self.pending:
                callback(KafkaError(KafkaError._UNKNOWN_TOPIC), object())
            return 0
    def factory(config):
        instance = CallbackFailure(config)
        instances.append(instance)
        return instance
    with pytest.raises(RuntimeError, match="Delivery incomplete"):
        common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"},
                       expected_partitions=1, producer_factory=factory)
    assert len(instances[0].attempts) == len(instances[0].sent) == 1


def test_metadata_authorization_error_is_not_hidden_by_readiness_wait():
    class Unauthorized(MetadataProducer):
        def list_topics(self, topic, timeout):
            return metadata(topic, partition_error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
        def produce(self, *args, **kwargs):
            pytest.fail("Must fail before enqueue")
    with pytest.raises(KafkaException):
        common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"},
                       expected_partitions=1, producer_factory=Unauthorized)


def test_wrong_partition_count_cannot_pass_producer_readiness(monkeypatch):
    clock = [1.0]
    monkeypatch.setattr(common.time, "perf_counter", lambda: clock[0])
    class WrongCount(MetadataProducer):
        def poll(self, timeout):
            clock[0] += max(timeout, .001)
        def produce(self, *args, **kwargs):
            pytest.fail("Must not enqueue into a differently partitioned topic")
    with pytest.raises(TimeoutError):
        common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"}, timeout=.25,
                       expected_partitions=12, producer_factory=WrongCount)


def test_unknown_topic_on_non_benchmark_name_is_not_retried():
    class OrdinaryTopic(MetadataProducer):
        def list_topics(self, *args, **kwargs):
            pytest.fail("No fresh-benchmark exception for production topic names")
        def produce(self, *args, **kwargs):
            raise KafkaException(KafkaError(KafkaError._UNKNOWN_TOPIC))
    with pytest.raises(KafkaException):
        common.publish([EVENT], "production", {"bootstrap.servers": "local"},
                       producer_factory=OrdinaryTopic)


def test_metadata_request_counter_includes_temporary_query_exception():
    instances = []
    class QueryExceptionOnce(MetadataProducer):
        def list_topics(self, topic, timeout):
            self.metadata_calls += 1
            if self.metadata_calls == 1:
                raise KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
            return metadata(topic)
    def factory(config):
        instance = QueryExceptionOnce(config)
        instances.append(instance)
        return instance
    result = common.publish([EVENT], TOPIC, {"bootstrap.servers": "local"},
                            expected_partitions=1, producer_factory=factory)
    assert result["producer_metadata_queries"] == instances[0].metadata_calls == 2
