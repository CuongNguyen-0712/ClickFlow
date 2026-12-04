"""Simulator v1 không cần MinIO/Kafka: đọc CSV trong bộ nhớ, kiểm tra lọc ngày, event_id, message C3."""
import io
import json
from datetime import date

import jsonschema

from src.common.config import ROOT
from src.sources import read_csv, simulator

HEADER = b"event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\r\n"
ROWS = [
    b"2019-10-31 23:59:59 UTC,view,1,2053013555631882655,,,1.0,10,4d3b30da-a5e4-49df-b1a8-ba5943f1dd33",
    b"2019-11-01 00:00:02 UTC,view,1003461,2053013555631882655,electronics.smartphone,xiaomi,489.07,520088904,4d3b30da-a5e4-49df-b1a8-ba5943f1dd33",
    b"2019-11-01 00:00:01 UTC,cart,5000088,2053013566100866035,,nan,293.65,530496790,",
    b"2019-11-01 00:00:02 UTC,view,1003461,2053013555631882655,electronics.smartphone,xiaomi,489.07,520088904,4d3b30da-a5e4-49df-b1a8-ba5943f1dd33",
    b"2019-11-02 00:00:00 UTC,view,2,2053013555631882655,,,2.0,20,",
    b"2019-11-02 00:00:01 UTC,view,3,2053013555631882655,,,3.0,30,",
]
SCHEMA = json.loads((ROOT / "contracts" / "event.schema.json").read_text(encoding="utf-8"))


def _csv(rows=ROWS):
    return io.BytesIO(HEADER + b"\r\n".join(rows) + b"\r\n")


def test_day_filter_keeps_line_numbers_and_stops_after_day():
    chunks = list(read_csv.iter_chunks(_csv(), chunk_size=2, day="2019-11-01"))
    linenos = [n for c in chunks for n in c.linenos]
    assert linenos == [3, 4, 5]  # header = dòng 1
    assert sum(c.table.num_rows for c in chunks) == 3


def test_early_stop_does_not_read_past_day():
    f = _csv(ROWS[:5] + [b"garbage that would fail to parse"])
    assert [n for c in read_csv.iter_chunks(f, chunk_size=1, day="2019-11-01") for n in c.linenos] == [3, 4, 5]


def test_messages_match_c3_and_sorted():
    msgs = [m for c in read_csv.iter_chunks(_csv(), chunk_size=10, day="2019-11-01")
            for m in simulator.to_messages(c, "2019-Nov.csv")]
    assert [m["event_time"] for _, m in msgs] == ["2019-11-01T00:00:01Z", "2019-11-01T00:00:02Z", "2019-11-01T00:00:02Z"]
    first = msgs[0][1]
    assert first["category_code"] is None and first["user_session"] is None and first["brand"] == "nan"
    assert msgs[1][1]["category_id"] == 2053013555631882655  # int64 không mất chính xác
    for _, m in msgs:
        m["produced_at"] = "2026-11-27T00:00:00.000Z"
        jsonschema.validate(m, SCHEMA)


def test_event_id_deterministic_and_distinct_for_identical_rows():
    run = lambda: [m["event_id"] for c in read_csv.iter_chunks(_csv(), day="2019-11-01")
                   for _, m in simulator.to_messages(c, "2019-Nov.csv")]
    ids = run()
    assert ids == run()
    assert len(set(ids)) == 3  # dòng 3 và 5 giống hệt nhau nhưng khác id


def test_bad_header_rejected():
    try:
        list(read_csv.iter_chunks(io.BytesIO(b"a,b\n1,2\n")))
    except ValueError:
        return
    raise AssertionError("header sai phải báo lỗi")


def test_source_file_for_day():
    assert simulator.source_file_for(date(2019, 11, 1)) == "2019-Nov.csv"
    assert simulator.source_file_for(date(2019, 10, 15)) == "2019-Oct.csv"


def test_pacer_speed(monkeypatch):
    clock = {"t": 0.0}
    slept = []
    monkeypatch.setattr(simulator.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(simulator.time, "sleep", lambda s: slept.append(round(s, 3)))
    p = simulator.Pacer(speed=100, max_rate=1)
    p.wait(1000)
    p.wait(1100)  # 100 s event-time / SPEED 100 = 1 s thực
    assert slept == [1.0]


# --- main(): luồng đầy đủ với nguồn trong bộ nhớ, metrics và producer giả ---

class _Metric:
    def inc(self, *_):
        pass

    def set(self, *_):
        pass

    def labels(self, *_):
        return self


class _FakeProducer:
    instances = []

    def __init__(self, on_delivery=None, fail_keys=()):
        self.sent, self.delivered, self.failed, self.last_error = [], 0, 0, None
        self._hook, self._fail_keys = on_delivery, set(fail_keys)
        _FakeProducer.instances.append(self)

    def send(self, value, key):
        self.sent.append((key, value))
        err = "boom" if key in self._fail_keys else None
        if err:
            self.failed, self.last_error = self.failed + 1, err
        else:
            self.delivered += 1
        self._hook(err, None)

    def poll(self, timeout=0):
        return 0

    def flush(self, timeout=60):
        return 0


def _patch_main(monkeypatch, rows=ROWS, fail_keys=()):
    from src.ingestion import producer

    monkeypatch.setattr(read_csv, "open_source", lambda name: _csv(rows))
    monkeypatch.setattr(simulator, "make_metrics", lambda port: {k: _Metric() for k in
                                                                ["sent", "delivered", "failed", "eps", "lag", "event_time"]})
    _FakeProducer.instances.clear()
    monkeypatch.setattr(producer, "EventProducer", lambda on_delivery=None: _FakeProducer(on_delivery, fail_keys))


def _logs(capsys):
    return [json.loads(l) for l in capsys.readouterr().out.splitlines() if l.startswith("{")]


def test_main_sends_c3_with_user_id_key(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-01", "--speed", "0"]) == 0
    sent = _FakeProducer.instances[0].sent
    assert [k for k, _ in sent] == [530496790, 520088904, 520088904]
    for _, m in sent:
        jsonschema.validate(m, SCHEMA)
    done = _logs(capsys)[-1]
    assert done["msg"] == "done" and done["sent"] == 3 and done["delivered"] == 3 and done["failed"] == 0


def test_main_limit_and_dry_run(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-01", "--speed", "0", "--dry-run", "--limit", "2"]) == 0
    assert _FakeProducer.instances == []
    assert _logs(capsys)[-1]["sent"] == 2


def test_main_fails_on_delivery_error(monkeypatch, capsys):
    _patch_main(monkeypatch, fail_keys={530496790})
    assert simulator.main(["--day", "2019-11-01", "--speed", "0"]) == 1
    done = _logs(capsys)[-1]
    assert done["level"] == "error" and done["failed"] == 1 and done["last_error"] == "boom"


def test_main_fails_when_day_has_no_events(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-05", "--speed", "0"]) == 1
    assert _logs(capsys)[-1]["msg"] == "không có sự kiện nào cho ngày này"


def test_event_producer_json_key_and_buffer_retry(monkeypatch):
    from src.ingestion import producer

    calls = []

    class FakeKafka:
        def __init__(self, conf):
            self.conf, self.full = conf, 1

        def produce(self, topic, value, key, on_delivery):
            if self.full:
                self.full -= 1
                raise BufferError
            calls.append((topic, value, key))
            on_delivery(None, None)

        def poll(self, timeout=0):
            return 0

    monkeypatch.setattr(producer, "Producer", FakeKafka)
    p = producer.EventProducer(overrides={"acks": "1"})
    assert p._p.conf["enable.idempotence"] is True and p._p.conf["acks"] == "1"
    p.send({"category_id": 2053013555631882655, "brand": "xiaomi"}, key=520088904)
    topic, value, key = calls[0]
    assert topic == "ecom.events.raw" and key == b"520088904"
    assert json.loads(value)["category_id"] == 2053013555631882655
    assert p.delivered == 1
