from concurrent.futures import Future
from types import SimpleNamespace

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.ingestion.create_topics import TopicConfigurationError, ensure_topics, topic_definitions


def spec():
    return {"topics": [{"name": "ecom.events.raw", "partitions": 6,
                        "replication_factor": 3,
                        "config": {"min.insync.replicas": "2", "retention.bytes": "1073741824"}}]}


class FakeAdmin:
    def __init__(self, exists=False, partitions=6, replicas=3, config=None, create_error=None):
        self.exists = exists
        self.partitions = partitions
        self.replicas = replicas
        self.config = config or spec()["topics"][0]["config"]
        self.create_error = create_error
        self.created = []

    def create_topics(self, topics, **kwargs):
        self.created = topics
        result = {}
        for topic in topics:
            future = Future()
            if self.create_error:
                future.set_exception(self.create_error)
            elif self.exists:
                future.set_exception(KafkaException(KafkaError(KafkaError.TOPIC_ALREADY_EXISTS)))
            else:
                future.set_result(None)
            result[topic.topic] = future
        return result

    def list_topics(self, topic, **kwargs):
        partitions = {i: SimpleNamespace(replicas=list(range(self.replicas)))
                      for i in range(self.partitions)}
        return SimpleNamespace(topics={topic: SimpleNamespace(partitions=partitions, error=None)},
                               brokers={i: SimpleNamespace(host=f"b{i}", port=9092) for i in (1, 2, 3)})

    def describe_configs(self, resources, **kwargs):
        future = Future()
        future.set_result({key: SimpleNamespace(value=value) for key, value in self.config.items()})
        return {resources[0]: future}


def test_creates_yaml_topic_and_checks_configuration():
    admin = FakeAdmin()
    result = ensure_topics(topic_definitions(spec()), admin)
    assert result == [{"topic": "ecom.events.raw", "status": "created", "partitions": 6, "replication_factor": 3}]
    assert admin.created[0].num_partitions == 6
    assert admin.created[0].replication_factor == 3
    assert admin.created[0].config["min.insync.replicas"] == "2"


def test_rerun_of_matching_topic_succeeds_without_altering_or_deleting_it():
    result = ensure_topics(topic_definitions(spec()), FakeAdmin(exists=True))
    assert result[0]["status"] == "already_exists"


@pytest.mark.parametrize("admin,field", [
    (FakeAdmin(exists=True, partitions=3), "partitions"),
    (FakeAdmin(exists=True, replicas=2), "replication_factor"),
    (FakeAdmin(exists=True, config={"min.insync.replicas": "1"}), "min.insync.replicas"),
])
def test_existing_topic_drift_is_reported_without_mutation(admin, field):
    with pytest.raises(TopicConfigurationError, match=field):
        ensure_topics(topic_definitions(spec()), admin)


def test_partition_and_name_overrides_create_isolated_experiment_topic():
    definitions = topic_definitions(spec(), partitions=1, topic="ecom.bench.e2.run1")
    assert definitions[0]["name"] == "ecom.bench.e2.run1"
    assert definitions[0]["partitions"] == 1
    assert spec()["topics"][0]["partitions"] == 6


@pytest.mark.parametrize("value", [0, -1, True, 1.5])
def test_invalid_partition_count_is_rejected_before_contacting_kafka(value):
    with pytest.raises(ValueError, match="partitions"):
        topic_definitions(spec(), partitions=value)


def test_unexpected_kafka_creation_errors_are_not_swallowed():
    failure = KafkaException(KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED))
    with pytest.raises(KafkaException):
        ensure_topics(topic_definitions(spec()), FakeAdmin(create_error=failure))

def test_new_topic_waits_for_controller_metadata_propagation():
    class PropagatingAdmin(FakeAdmin):
        reads = 0

        def describe_configs(self, resources, **kwargs):
            self.reads += 1
            if self.reads == 1:
                future = Future()
                future.set_exception(KafkaException(KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)))
                return {resources[0]: future}
            return super().describe_configs(resources, **kwargs)

    admin = PropagatingAdmin()
    assert ensure_topics(topic_definitions(spec()), admin)[0]["status"] == "created"
    assert admin.reads == 2


@pytest.fixture(autouse=True)
def broker_readiness_boundary(monkeypatch):
    from src.ingestion import topic_readiness
    invocations = []
    def ready(brokers, topic, partitions, **kwargs):
        invocations.append((set(brokers), topic, partitions, kwargs))
        return {'brokers': sorted(brokers), 'verified_rounds': 2, 'observations': []}
    monkeypatch.setattr(topic_readiness, 'wait_for_brokers', ready)
    return invocations


def test_only_new_topics_wait_for_all_advertised_brokers(broker_readiness_boundary):
    ensure_topics(topic_definitions(spec()), FakeAdmin())
    assert broker_readiness_boundary == [({1, 2, 3}, 'ecom.events.raw', 6, {'timeout': 20})]
    ensure_topics(topic_definitions(spec()), FakeAdmin(exists=True))
    assert len(broker_readiness_boundary) == 1
