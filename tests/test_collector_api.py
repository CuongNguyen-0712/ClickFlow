"""C2 HTTP boundary tests use a fake broker, not a fake route."""
import asyncio

import pytest
from fastapi.testclient import TestClient

from src.ingestion.collector_api.main import create_app


def event(**updates):
    return {"event_time": "2019-11-01T00:00:00Z", "event_type": "view", "product_id": 1,
            "category_id": 2053013553056579841, "category_code": None, "brand": None,
            "price": 1.0, "user_id": 42, "user_session": None,
            "event_id": "row-1", "source_file": "2019-Nov.csv", "produced_at": "2026-12-08T08:00:00Z", **updates}


class FakeProducer:
    def __init__(self, **options):
        self.options = options
        self.messages = []
        self.started = False
        self.stopped = False
        self.fail_send = None
        self.start_error = None

    async def start(self):
        if self.start_error:
            raise self.start_error
        self.started = True

    async def stop(self):
        self.stopped = True

    async def send(self, topic, value, key):
        if self.fail_send == len(self.messages):
            raise RuntimeError("broker disconnected")
        self.messages.append((topic, value, key))
        future = asyncio.get_running_loop().create_future()
        future.set_result(object())
        return future


@pytest.fixture
def collector():
    instances = []

    def factory(**options):
        instances.append(FakeProducer(**options))
        return instances[-1]

    app = create_app(producer_factory=factory)
    with TestClient(app) as client:
        yield client, instances, app
    assert all(instance.stopped for instance in instances)


def test_health_and_metrics_do_not_require_a_broker(collector):
    client, instances, _ = collector
    assert client.get("/health").json() == {"status": "ok"}
    response = client.get("/metrics")
    assert response.status_code == 200 and "text/plain" in response.headers["content-type"]
    assert not instances


def test_202_only_after_acknowledged_messages_with_utf8_user_keys(collector):
    client, instances, app = collector
    response = client.post("/events", json=[event(), event(event_id="row-2", user_id=1234567890123456789)])
    assert response.status_code == 202 and response.json() == {"accepted": 2}
    producer = instances[0]
    assert producer.started
    assert producer.options["enable_idempotence"] is True
    assert producer.options["acks"] == "all" and producer.options["compression_type"] == "lz4"
    assert [item[2] for item in producer.messages] == [b"42", b"1234567890123456789"]
    assert app.state.registry.get_sample_value("collector_events_delivered_total") == 2


@pytest.mark.parametrize("payload", [[], {}, [event()] * 501, None])
def test_invalid_batch_returns_400_without_connecting_to_kafka(collector, payload):
    client, instances, _ = collector
    response = client.post("/events", json=payload)
    assert response.status_code == 400
    assert response.json()["errors"][0]["index"] == -1
    assert not instances


@pytest.mark.parametrize("field,value", [
    ("event_type", "refund"), ("price", -1), ("price", "1"), ("product_id", True),
    ("category_id", 9223372036854775808), ("event_time", "2019-11-01 00:00:00"),
    ("produced_at", "2026-99-99T00:00:00Z"), ("user_session", "bad-uuid"),
    ("event_id", ""), ("extra", 1),
])
def test_invalid_event_rejects_the_entire_batch(collector, field, value):
    client, instances, _ = collector
    response = client.post("/events", json=[event(), event(**{field: value})])
    assert response.status_code == 400
    errors = response.json()["errors"]
    assert errors[0]["index"] == 1 and errors[0]["field"] == field
    assert not instances


def test_nullable_columns_are_required_keys(collector):
    client, instances, _ = collector
    payload = event()
    del payload["brand"]
    response = client.post("/events", json=[payload])
    assert response.status_code == 400 and response.json()["errors"][0]["field"] == "brand"
    assert not instances


@pytest.mark.parametrize("content", ['[', '[NaN]', '[Infinity]'])
def test_malformed_or_nonfinite_json_is_a_batch_error(collector, content):
    client, instances, _ = collector
    response = client.post("/events", content=content, headers={"content-type": "application/json"})
    assert response.status_code == 400 and response.json()["errors"][0]["index"] == -1
    assert not instances


def test_send_failure_is_503_with_partial_delivery_possible(collector):
    client, instances, _ = collector
    assert client.post("/events", json=[event()]).status_code == 202
    instances[0].fail_send = 2
    response = client.post("/events", json=[event(event_id="row-2"), event(event_id="row-3")])
    assert response.status_code == 503
    assert len(instances[0].messages) == 2  # first record in the failed request was already queued
    assert "disconnected" not in response.text
    assert client.get("/health").status_code == 200


def test_failed_connection_can_recover_without_restarting_health():
    instances = []

    def factory(**options):
        p = FakeProducer(**options)
        if not instances:
            p.start_error = RuntimeError("internal broker address")
        instances.append(p)
        return p

    with TestClient(create_app(producer_factory=factory)) as client:
        assert client.post("/events", json=[event()]).status_code == 503
        assert client.get("/health").status_code == 200
        assert client.post("/events", json=[event()]).status_code == 202
    assert len(instances) == 2 and all(p.stopped for p in instances)


def test_non_utf8_json_is_rejected_before_kafka(collector):
    import json

    client, instances, _ = collector
    response = client.post("/events", content=json.dumps([event()]).encode("utf-16"),
                           headers={"content-type": "application/json"})
    assert response.status_code == 400
    assert not instances


def test_acknowledgements_are_counted_even_if_a_later_enqueue_fails(collector):
    client, instances, app = collector
    assert client.post("/events", json=[event()]).status_code == 202
    instances[0].fail_send = 2
    assert client.post("/events", json=[event(event_id="row-2"), event(event_id="row-3")]).status_code == 503
    assert app.state.registry.get_sample_value("collector_events_delivered_total") == 2


def test_body_size_is_bounded_before_kafka(collector, monkeypatch):
    from src.ingestion.collector_api import main

    client, instances, _ = collector
    monkeypatch.setattr(main, "MAX_BODY_BYTES", 8)
    response = client.post("/events", json=[event()])
    assert response.status_code == 400 and response.json()["errors"][0]["index"] == -1
    assert not instances


def test_maximum_valid_batch_is_accepted(collector):
    client, instances, _ = collector
    response = client.post("/events", json=[event(event_id=str(i)) for i in range(500)])
    assert response.status_code == 202 and response.json()["accepted"] == 500
    assert len(instances[0].messages) == 500


def test_delivery_deadline_returns_503_instead_of_waiting_forever():
    import copy
    from src.common.config import load

    class NeverAcknowledged(FakeProducer):
        async def send(self, topic, value, key):
            self.future = asyncio.get_running_loop().create_future()
            return self.future

    instances = []

    def factory(**options):
        instances.append(NeverAcknowledged(**options))
        return instances[-1]

    settings = copy.deepcopy(load())
    settings["collector"]["delivery_timeout_seconds"] = 0.01
    with TestClient(create_app(settings, producer_factory=factory)) as client:
        assert client.post("/events", json=[event()]).status_code == 503
        assert client.get("/health").status_code == 200
    assert instances[0].future.cancelled() and instances[0].stopped


def test_already_done_ack_is_recorded_before_the_next_enqueue():
    app = None

    class ImmediateAcknowledgements(FakeProducer):
        async def send(self, topic, value, key):
            if self.messages:
                assert app.state.registry.get_sample_value("collector_events_delivered_total") == len(self.messages)
            return await super().send(topic, value, key)

    app = create_app(producer_factory=ImmediateAcknowledgements)
    with TestClient(app) as client:
        response = client.post("/events", json=[event(), event(event_id="row-2")])
        assert response.status_code == 202
        assert app.state.registry.get_sample_value("collector_events_delivered_total") == 2


def test_excessive_json_nesting_is_a_batch_error_without_kafka(collector):
    client, instances, _ = collector
    response = client.post("/events", content="[" * 1100 + "]" * 1100,
                           headers={"content-type": "application/json"})
    assert response.status_code == 400
    assert response.json()["errors"][0]["index"] == -1
    assert not instances


def raw_price_batch(token):
    import json

    second = json.dumps(event(event_id="row-2")).replace('"price": 1.0', '"price": ' + token)
    return "[" + json.dumps(event()) + "," + second + "]"


@pytest.mark.parametrize("token", ["-1e-400", "-1e-9999"])
def test_negative_decimal_price_cannot_underflow_before_validation(collector, token):
    client, instances, _ = collector
    response = client.post("/events", content=raw_price_batch(token),
                           headers={"content-type": "application/json"})
    assert response.status_code == 400
    error = response.json()["errors"][0]
    assert error["index"] == 1 and error["field"] == "price"
    assert not instances


@pytest.mark.parametrize("field", ["brand", "category_code", "event_id", "source_file"])
@pytest.mark.parametrize("surrogate", ["\ud800", "\udfff"])
def test_nonencodable_string_rejects_the_entire_batch(collector, field, surrogate):
    import json

    client, instances, _ = collector
    second = event(event_id="row-2")
    second[field] = surrogate
    body = json.dumps([event(), second])
    response = client.post("/events", content=body, headers={"content-type": "application/json"})
    assert response.status_code == 400
    error = response.json()["errors"][0]
    assert error["index"] == 1 and error["field"] == field
    assert not instances


@pytest.mark.parametrize("token,expected", [("0.1", .1), ("1e-400", 0.0), ("-0.0", -0.0)])
def test_valid_decimal_prices_keep_float_wire_values_and_bigint_precision(collector, token, expected):
    import json

    client, instances, _ = collector
    response = client.post("/events", content=raw_price_batch(token),
                           headers={"content-type": "application/json"})
    assert response.status_code == 202
    wire = json.loads(instances[0].messages[1][1])
    assert type(wire["price"]) is float and wire["price"] == expected
    assert type(wire["category_id"]) is int and wire["category_id"] == 2053013553056579841


@pytest.mark.parametrize("field,value", [("price", True), ("user_id", True), ("product_id", 1.0)])
def test_decimal_parser_does_not_enable_bool_or_integer_coercion(collector, field, value):
    client, instances, _ = collector
    response = client.post("/events", json=[event(), event(**{field: value})])
    assert response.status_code == 400
    error = response.json()["errors"][0]
    assert error["index"] == 1 and error["field"] == field
    assert not instances


def test_unrepresentable_decimal_exponent_is_rejected_without_kafka(collector):
    client, instances, _ = collector
    response = client.post("/events", content=raw_price_batch("1e999999999999999999999"),
                           headers={"content-type": "application/json"})
    assert response.status_code == 400
    assert not instances


def test_escaped_surrogate_pair_is_preserved_as_valid_utf8(collector):
    import json

    client, instances, _ = collector
    brand = "caf\u00e9 \U0001f4e6"
    response = client.post("/events", content=json.dumps([event(brand=brand)]),
                           headers={"content-type": "application/json"})
    assert response.status_code == 202
    wire = instances[0].messages[0][1]
    assert brand.encode("utf-8") in wire
    assert json.loads(wire)["brand"] == brand
