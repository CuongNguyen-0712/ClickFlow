from types import SimpleNamespace
import pytest
from confluent_kafka import KafkaError, KafkaException
from src.ingestion import topic_readiness as common


def broker_map():
    return {bid: SimpleNamespace(host=f"b{bid}", port=bid) for bid in (1, 2, 3)}


def response(bid, topic, *, error=None, origin=None):
    detail = SimpleNamespace(error=error, partitions={0: SimpleNamespace(
        leader=1, error=None, isrs=[1, 2, 3])})
    return SimpleNamespace(orig_broker_id=bid if origin is None else origin, topics={topic: detail})


def fake_clock(monkeypatch):
    clock = [1.0]
    monkeypatch.setattr(common.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(common.time, "sleep", lambda wait: clock.__setitem__(0, clock[0] + wait))
    return clock


def test_all_broker_barrier_requires_each_real_response_origin_twice(monkeypatch):
    clock = fake_clock(monkeypatch)
    instances = {}
    class Client:
        def __init__(self, config):
            self.bid = int(config["bootstrap.servers"].split(":")[-1])
            self.calls = 0
            instances[self.bid] = self
        def list_topics(self, topic, timeout):
            self.calls += 1
            if self.bid == 2 and self.calls == 1:
                return response(self.bid, topic, error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART))
            if self.bid == 3 and self.calls == 1:
                return response(self.bid, topic, origin=1)
            return response(self.bid, topic)
    proof = common.wait_for_brokers(broker_map(), "clickflow.bench.ready", 1, timeout=2,
                                     admin_factory=Client)
    assert proof["brokers"] == [1, 2, 3]
    assert proof["verified_rounds"] == 2
    ready = [view for view in proof["observations"] if view["ready"]]
    assert {view["broker_id"] for view in ready} == {1, 2, 3}
    assert all(view["origin"] == view["broker_id"] for view in ready)
    assert all(client.calls >= 2 for client in instances.values())


def test_one_unpropagated_broker_cannot_pass_and_deadline_is_finite(monkeypatch):
    clock = fake_clock(monkeypatch)
    class Client:
        def __init__(self, config):
            self.bid = int(config["bootstrap.servers"].split(":")[-1])
        def list_topics(self, topic, timeout):
            return response(self.bid, topic, error=KafkaError(KafkaError.UNKNOWN_TOPIC_OR_PART)
                            if self.bid == 3 else None)
    with pytest.raises(TimeoutError):
        common.wait_for_brokers(broker_map(), "clickflow.bench.ready", 1, timeout=.25,
                                admin_factory=Client)
    assert clock[0] <= 1.251


def test_broker_authorization_error_is_not_treated_as_propagation(monkeypatch):
    fake_clock(monkeypatch)
    class Client:
        def __init__(self, config):
            self.bid = int(config["bootstrap.servers"].split(":")[-1])
        def list_topics(self, topic, timeout):
            return response(self.bid, topic, error=KafkaError(KafkaError.TOPIC_AUTHORIZATION_FAILED)
                            if self.bid == 2 else None)
    with pytest.raises(KafkaException):
        common.wait_for_brokers(broker_map(), "clickflow.bench.ready", 1, timeout=2,
                                admin_factory=Client)
