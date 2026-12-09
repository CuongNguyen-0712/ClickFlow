import csv
import math
from collections import Counter

import pytest

from benchmarks.ingestion_common import load_sample, producer_config, reconcile, publish, publish_application

COLUMNS = ["event_time", "event_type", "product_id", "category_id", "category_code",
           "brand", "price", "user_id", "user_session"]


def sample_file(tmp_path, *, price="1.5"):
    path = tmp_path / "sample.csv"
    with path.open("w", encoding="utf-8", newline="") as out:
        writer = csv.writer(out)
        writer.writerow(COLUMNS)
        row = ["2019-11-01 00:00:00 UTC", "view", "1", "2053013555631882655",
               "", "", price, "7", ""]
        writer.writerow(row)
        writer.writerow(row)
    return path


def test_sample_preserves_physical_duplicate_rows_with_stable_distinct_ids(tmp_path):
    path = sample_file(tmp_path)
    events, manifest = load_sample(path, "2019-11-01", 2)
    again, _ = load_sample(path, "2019-11-01", 2)
    assert events == again
    assert len({event["event_id"] for event in events}) == 2
    assert events[0]["category_id"] == 2053013555631882655
    assert events[0]["brand"] is None
    assert events[0]["event_time"] == "2019-11-01T00:00:00Z"
    assert manifest["rows"] == 2
    assert manifest["scope"] == "finite_sample"
    assert len(manifest["sha256"]) == 64


def test_sample_rejects_missing_day_and_nonfinite_price(tmp_path):
    path = sample_file(tmp_path)
    with pytest.raises(ValueError, match="Need 2"):
        load_sample(path, "2019-11-02", 2)
    path = sample_file(tmp_path, price="NaN")
    with pytest.raises(ValueError, match="price"):
        load_sample(path, "2019-11-01", 2)


def test_reconciliation_detects_equal_count_missing_duplicate_and_foreign_ids():
    result = reconcile(["a", "b", "c"], Counter({"a": 2, "foreign": 1}))
    assert result["matched"] is False
    assert result["missing"] == 2
    assert result["duplicates"] == 1
    assert result["unexpected"] == 1
    assert reconcile(["a", "b"], Counter({"b": 1, "a": 1}))["matched"] is True


def test_unsafe_acks_comparison_cannot_keep_idempotence_enabled():
    base = {"kafka": {"bootstrap_servers": "localhost:29092"},
            "producer": {"enable.idempotence": True, "acks": "all", "linger.ms": 20}}
    unsafe = producer_config(base, "none", "1")
    safe = producer_config(base, "lz4", "all")
    assert unsafe["enable.idempotence"] is False
    assert safe["enable.idempotence"] is True
    assert unsafe["acks"] == "1"
    assert base["producer"]["acks"] == "all"


class FakeProducer:
    def __init__(self, config):
        self.config = config
        self.pending = []
        self.sent = []

    def produce(self, topic, value, key, on_delivery):
        self.sent.append((topic, value, key))
        self.pending.append(on_delivery)

    def poll(self, timeout):
        pass

    def flush(self, timeout):
        for callback in self.pending:
            callback(None, object())
        self.pending.clear()
        return 0


def test_publish_only_counts_acknowledged_events_and_preserves_user_key():
    instances = []

    def factory(config):
        instance = FakeProducer(config)
        instances.append(instance)
        return instance

    result = publish([{"event_id": "a", "user_id": 7}], "isolated",
                     {"bootstrap.servers": "local"}, producer_factory=factory)
    assert result["delivered"] == 1
    assert result["delivery_errors"] == 0
    assert instances[0].sent[0][2] == b"7"
    assert result["acknowledged_ids"] == ["a"]
    assert math.isfinite(result["records_per_second"])


def test_publish_pending_flush_and_callback_error_fail_the_run():
    class Pending(FakeProducer):
        def flush(self, timeout):
            return len(self.pending)

    class Failed(FakeProducer):
        def flush(self, timeout):
            for callback in self.pending:
                callback(RuntimeError("broker unavailable"), object())
            return 0

    for factory in (Pending, Failed):
        with pytest.raises(RuntimeError):
            publish([{"event_id": "a", "user_id": 1}], "isolated",
                    {"bootstrap.servers": "local"}, producer_factory=factory)


def test_reconciliation_rejects_duplicates_and_foreign_ids_without_any_missing_id():
    assert reconcile(["a"], Counter({"a": 2}))["matched"] is False
    assert reconcile(["a"], Counter({"a": 1, "foreign": 1}))["matched"] is False


def test_application_engine_uses_the_pipeline_topic_and_refuses_missing_acknowledgements():
    class Application:
        def __init__(self, config, **kwargs):
            assert config["kafka"]["topic"] == "isolated"
            self.events = []
        def send(self, event):
            self.events.append(event)
        def flush(self, timeout):
            return 0
        def stats(self):
            return {"delivered": len(self.events), "failed": 0, "bytes_sent": 100,
                    "delivery_latency_sum_s": .1}
    result = publish_application([{"event_id": "a", "user_id": 7}], "isolated",
                                 {"bootstrap.servers": "local", "acks": "all"},
                                 producer_factory=Application)
    assert result["engine"] == "EventProducer"
    assert result["acknowledged_ids"] == ["a"]
    class Lost(Application):
        def stats(self):
            return {"delivered": 0, "failed": 0}
    with pytest.raises(RuntimeError, match="acknowledge"):
        publish_application([{"event_id": "a", "user_id": 7}], "isolated",
                            {"bootstrap.servers": "local", "acks": "all"},
                            producer_factory=Lost)


@pytest.mark.parametrize("timeout", [float("nan"), float("inf"), -1, 0])
def test_all_public_benchmark_deadlines_reject_nonfinite_or_nonpositive_values(timeout):
    from benchmarks.ingestion_common import consume_snapshot, create_topic
    config = {"bootstrap.servers": "not-a-network-host"}
    with pytest.raises(ValueError):
        publish([{"event_id": "a", "user_id": 1}], "isolated", config, timeout=timeout)
    with pytest.raises(ValueError):
        publish_application([{"event_id": "a", "user_id": 1}], "isolated", config, timeout=timeout)
    with pytest.raises(ValueError):
        consume_snapshot("not-a-network-host", "isolated", 1, ["a"], timeout=timeout)
    with pytest.raises(ValueError):
        create_topic("not-a-network-host", "clickflow.bench.unit", 1, timeout=timeout)


@pytest.mark.parametrize("overrun_stage", ["send", "flush"])
def test_application_producer_rejects_a_final_send_or_flush_crossing_deadline(monkeypatch, overrun_stage):
    from benchmarks import ingestion_common
    clock = [1.0]
    budgets = []
    monkeypatch.setattr(ingestion_common.time, "perf_counter", lambda: clock[0])
    class SlowApplication:
        def __init__(self, config, **kwargs):
            self.queue_timeout = kwargs.get("queue_timeout", 30)
            budgets.append(self.queue_timeout)
        def send(self, event):
            budgets.append(self.queue_timeout)
            if overrun_stage == "send":
                clock[0] += 1
        def flush(self, timeout):
            if overrun_stage == "flush":
                clock[0] += 1
        def stats(self):
            return {"delivered": 1, "failed": 0, "bytes_sent": 100, "delivery_latency_sum_s": .01}
    with pytest.raises(TimeoutError):
        publish_application([{"event_id": "a", "user_id": 1}], "isolated",
                            {"bootstrap.servers": "local"}, timeout=.01,
                            producer_factory=SlowApplication)
    assert all(0 < value <= .01 for value in budgets)


def test_paced_producer_never_sleeps_past_remaining_deadline(monkeypatch):
    from benchmarks import ingestion_common
    clock, waits = [1.0], []
    monkeypatch.setattr(ingestion_common.time, "perf_counter", lambda: clock[0])
    def sleep(seconds):
        waits.append(seconds)
        clock[0] += seconds
    monkeypatch.setattr(ingestion_common.time, "sleep", sleep)
    events = [{"event_id": str(i), "user_id": i} for i in range(2)]
    with pytest.raises(TimeoutError):
        publish(events, "isolated", {"bootstrap.servers": "local"}, timeout=.01,
                rate=.01, producer_factory=FakeProducer)
    assert all(wait <= .01 for wait in waits)
    assert clock[0] < 1.1
