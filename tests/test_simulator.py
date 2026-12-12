"""Simulator không cần MinIO/Kafka/Collector API: CSV trong bộ nhớ hoặc file tạm, sink giả, httpx.MockTransport."""
import io
import json
import time
from datetime import date

import httpx
import jsonschema
import pytest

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
TS = b"2026-11-27T00:00:00.000Z"


def _csv(rows=ROWS):
    return io.BytesIO(HEADER + b"\r\n".join(rows) + b"\r\n")


def _messages(source=None, day="2019-11-01", chunk_size=10):
    """[(epoch, dict C3, key)] như simulator sẽ gửi."""
    out = []
    for c in read_csv.iter_chunks(source or _csv(), chunk_size, day=day):
        epochs, bodies, keys = simulator.build_payloads(c, "2019-Nov.csv")
        out += [(e, json.loads(simulator.finish(b, TS)), k) for e, b, k in zip(epochs, bodies, keys)]
    return out


def _many_rows(days=("2019-11-01", "2019-11-02", "2019-11-03"), per_day=300):
    rows = []
    for d in days:
        for i in range(per_day):
            rows.append(f"{d} 00:{i // 60:02d}:{i % 60:02d} UTC,view,{i},2053013555631882655,,b,1.5,{i % 7},".encode())
    return rows


# --- read_csv -------------------------------------------------------------------------------------------------


def test_day_filter_keeps_line_numbers_and_stops_after_day():
    chunks = list(read_csv.iter_chunks(_csv(), chunk_size=2, day="2019-11-01"))
    assert [n for c in chunks for n in c.linenos] == [3, 4, 5]  # header = dòng 1
    assert sum(c.table.num_rows for c in chunks) == 3


def test_early_stop_does_not_read_past_day():
    f = _csv(ROWS[:5] + [b"garbage that would fail to parse"])
    assert [n for c in read_csv.iter_chunks(f, chunk_size=1, day="2019-11-01") for n in c.linenos] == [3, 4, 5]


@pytest.mark.parametrize("block_size", [7, 64, 1 << 20])
def test_skip_before_matches_sequential_line_numbers(block_size, monkeypatch):
    rows = _many_rows()
    expected = [(n, l) for n, l in enumerate(rows, start=2) if l.startswith(b"2019-11-02")]
    real = read_csv.skip_before
    monkeypatch.setattr(read_csv, "skip_before", lambda f, p, n: real(f, p, n, block_size=block_size))
    got = [(n, l) for c in read_csv.iter_chunks(_csv(rows), 100, day="2019-11-02") for n, l in zip(c.linenos, c.lines)]
    assert got == expected


def test_skip_before_day_not_in_file():
    assert list(read_csv.iter_chunks(_csv(_many_rows()), 100, day="2019-11-09")) == []


def test_bad_header_rejected():
    with pytest.raises(ValueError):
        list(read_csv.iter_chunks(io.BytesIO(b"a,b\n1,2\n")))


# --- payload C3 -----------------------------------------------------------------------------------------------


def test_payloads_match_c3_sorted_and_keyed():
    msgs = _messages()
    assert [m["event_time"] for _, m, _ in msgs] == ["2019-11-01T00:00:01Z", "2019-11-01T00:00:02Z", "2019-11-01T00:00:02Z"]
    first = msgs[0][1]
    assert first["category_code"] is None and first["user_session"] is None and first["brand"] == "nan"
    assert msgs[1][1]["category_id"] == 2053013555631882655  # int64 không mất chính xác
    assert msgs[1][1]["price"] == 489.07 and msgs[1][1]["produced_at"] == TS.decode()
    assert [k for _, _, k in msgs] == [b"530496790", b"520088904", b"520088904"]
    assert [e for e, _, _ in msgs] == [1572566401, 1572566402, 1572566402]
    for _, m, _ in msgs:
        jsonschema.validate(m, SCHEMA)


def test_payload_escapes_strings_and_nonfinite_price():
    rows = [b'2019-11-01 00:00:00 UTC,view,1,2,"a\\b ""q""",t\tab,nan,5,',
            b"2019-11-01 00:00:00 UTC,view,1,2,,x,inf,5,"]
    msgs = _messages(_csv(rows))
    assert msgs[0][1]["category_code"] == 'a\\b "q"' and msgs[0][1]["brand"] == "t\tab"
    assert msgs[0][1]["price"] is None and msgs[1][1]["price"] is None  # NaN/inf -> null, bronze sẽ quarantine


def test_event_id_deterministic_and_distinct_for_identical_rows():
    ids = [m["event_id"] for _, m, _ in _messages()]
    assert ids == [m["event_id"] for _, m, _ in _messages()]
    assert len(set(ids)) == 3  # dòng 3 và 5 giống hệt nhau nhưng khác id
    assert ids[0] == simulator.event_id("2019-Nov.csv", 4, ROWS[2])


def test_produced_at_format():
    v = simulator.ProducedAt().now().decode()
    assert len(v) == 24 and v.endswith("Z") and v[10] == "T" and v[19] == "."


def test_source_file_and_days():
    assert simulator.source_file_for(date(2019, 11, 1)) == "2019-Nov.csv"
    assert simulator.source_file_for(date(2019, 10, 15)) == "2019-Oct.csv"
    assert simulator.parse_days("2019-11-01") == [date(2019, 11, 1)]
    assert simulator.parse_days("2019-11-03, 2019-11-01") == [date(2019, 11, 1), date(2019, 11, 3)]
    assert simulator.parse_days("2019-10-31..2019-11-02") == [date(2019, 10, 31), date(2019, 11, 1), date(2019, 11, 2)]
    with pytest.raises(ValueError):
        simulator.parse_days("2019-11-02..2019-11-01")


# --- nhịp phát ------------------------------------------------------------------------------------------------


def test_pacer_schedule():
    p = simulator.Pacer(speed=100, max_rate=1)
    assert p.due(1000, now=5.0) == 5.0
    assert p.due(1100, now=5.1) == 6.0  # 100 s event_time / SPEED 100 = 1 s thực, neo vào sự kiện đầu
    m = simulator.Pacer(speed=0, max_rate=200)
    assert [m.due(0, now=1.0) for _ in range(3)] == [1.0, 1.005, 1.01]


def test_achieved_tolerance():
    ok = simulator.achieved(1000, 0, 0, 10_000, 500, 10.2)
    assert ok["speed_actual"] == 980.39 and ok["within_tolerance"]
    slow = simulator.achieved(0, 50_000, 0, 0, 400_001, 10.0)
    assert slow["rate_actual"] == 40_000 and slow["error_pct"] == -20.0 and not slow["within_tolerance"]


def _timed_run(tmp_path, monkeypatch, rows, **kw):
    path = tmp_path / "2019-Nov.csv"
    path.write_bytes(HEADER + b"\r\n".join(rows) + b"\r\n")
    monkeypatch.setattr(simulator, "_report", None)
    return simulator.replay_day(day="2019-11-01", file=str(path), dry_run=True, log_interval=60, **kw)


def test_speed_mode_within_5_percent(tmp_path, monkeypatch):
    rows = [f"2019-11-01 00:{s // 60:02d}:{s % 60:02d} UTC,view,{s},2,,b,1.0,{s},".encode()
            for s in range(0, 240, 2) for _ in range(5)]  # 600 sự kiện trong 238 s event_time
    r = _timed_run(tmp_path, monkeypatch, rows, speed=200, max_rate=1)  # ~1.19 s thực
    assert r["ok"] and r["sent"] == 600 and r["within_tolerance"], r


def test_max_rate_mode_within_5_percent(tmp_path, monkeypatch):
    rows = [f"2019-11-01 00:00:00 UTC,view,{i},2,,b,1.0,{i},".encode() for i in range(6000)]
    r = _timed_run(tmp_path, monkeypatch, rows, speed=0, max_rate=5000)  # ~1.2 s
    assert r["ok"] and r["within_tolerance"] and r["rate_target"] == 5000, r


# --- HTTP sink ------------------------------------------------------------------------------------------------


def _http(handler, **kw):
    client = httpx.Client(transport=httpx.MockTransport(handler))
    return simulator.HttpSink("http://collector/events", client=client, **kw)


def _payload(i):
    return simulator.finish(f'{{"i":{i},"produced_at":"'.encode(), TS)


def test_http_batches_up_to_max_batch_and_lingers(monkeypatch):
    batches = []

    def handler(req):
        batches.append(json.loads(req.content))
        return httpx.Response(202, json={"accepted": len(batches[-1])})

    sink = _http(handler, max_batch=3, linger_s=0.05)
    for i in range(7):
        sink.send_raw(_payload(i), b"k")
    assert [len(b) for b in batches] == [3, 3]
    sink.poll()  # chưa tới hạn linger
    assert len(batches) == 2
    sink.wait_until(time.monotonic() + 0.1)  # nghỉ giữa hai sự kiện vẫn gửi lô lẻ đúng hạn
    assert [len(b) for b in batches] == [3, 3, 1] and batches[2][0]["i"] == 6
    assert sink.delivered == 7 and sink.failed == 0 and sink.requests == {"202": 3}


def test_http_400_rejects_whole_batch_without_retry(caplog):
    calls = []

    def handler(req):
        calls.append(1)
        return httpx.Response(400, json={"errors": [{"index": 1, "field": "price", "message": "bad"}]})

    sink = _http(handler, max_batch=2)
    sink.send_raw(_payload(0), b"k")
    sink.send_raw(_payload(1), b"k")
    assert len(calls) == 1 and sink.failed == 2 and sink.delivered == 0
    assert "HTTP 400" in sink.last_error


def test_http_retries_503_and_network_errors(monkeypatch):
    monkeypatch.setattr(simulator.time, "sleep", lambda s: None)
    seq = iter(["503", "error", "202"])

    def handler(req):
        r = next(seq)
        if r == "error":
            raise httpx.ConnectError("refused")
        return httpx.Response(int(r))

    sink = _http(handler, max_batch=1, retries=5)
    sink.send_raw(_payload(0), b"k")
    assert sink.delivered == 1 and sink.failed == 0 and sink.requests == {"503": 1, "error": 1, "202": 1}


def test_http_gives_up_after_retries(monkeypatch):
    monkeypatch.setattr(simulator.time, "sleep", lambda s: None)
    sink = _http(lambda req: httpx.Response(503), max_batch=1, retries=2)
    sink.send_raw(_payload(0), b"k")
    assert sink.failed == 1 and sink.requests == {"503": 3}


# --- main(): luồng đầy đủ -------------------------------------------------------------------------------------


class _FakeMetrics:
    instances = []

    def __init__(self, port):
        self.snapshots = []
        _FakeMetrics.instances.append(self)

    def update(self, s):
        self.snapshots.append(s)


class _FakeKafka:
    instances = []

    def __init__(self, fail_keys=()):
        self.sent, self.delivered, self.failed, self.last_error = [], 0, 0, None
        self._fail_keys = set(fail_keys)
        _FakeKafka.instances.append(self)

    def send_raw(self, payload, key):
        self.sent.append((key, json.loads(payload)))
        if key in self._fail_keys:
            self.failed, self.last_error = self.failed + 1, "boom"
        else:
            self.delivered += 1

    def wait_until(self, t):
        pass

    def poll(self):
        pass

    def flush(self, timeout=60):
        return 0

    def stats(self):
        return {}


def _patch_main(monkeypatch, rows=ROWS, fail_keys=()):
    monkeypatch.setattr(read_csv, "open_source", lambda name: _csv(rows))
    _FakeMetrics.instances.clear()
    _FakeKafka.instances.clear()
    monkeypatch.setattr(simulator, "Metrics", _FakeMetrics)
    monkeypatch.setattr(simulator, "kafka_sink", lambda: _FakeKafka(fail_keys))


def _logs(capsys):
    return [json.loads(l) for l in capsys.readouterr().out.splitlines() if l.startswith("{")]


def test_main_sends_c3_with_user_id_key(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-01", "--speed", "0", "--mode", "producer"]) == 0
    sent = _FakeKafka.instances[0].sent
    assert [k for k, _ in sent] == [b"530496790", b"520088904", b"520088904"]
    for _, m in sent:
        jsonschema.validate(m, SCHEMA)
    done = _logs(capsys)[-1]
    assert done["msg"] == "done" and done["sent"] == 3 and done["delivered"] == 3 and done["failed"] == 0
    last = _FakeMetrics.instances[0].snapshots[-1]
    assert last["day"] == "2019-11-01" and last["sent"] == 3 and last["delivered"] == 3


def test_main_limit_and_dry_run(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-01", "--speed", "0", "--dry-run", "--limit", "2"]) == 0
    assert _FakeKafka.instances == []
    assert _logs(capsys)[-1]["sent"] == 2


def test_main_fails_on_delivery_error(monkeypatch, capsys):
    _patch_main(monkeypatch, fail_keys={b"530496790"})
    assert simulator.main(["--day", "2019-11-01", "--speed", "0", "--mode", "producer"]) == 1
    done = _logs(capsys)[-1]
    assert done["level"] == "error" and done["failed"] == 1 and done["last_error"] == "boom"


def test_main_fails_when_day_has_no_events(monkeypatch, capsys):
    _patch_main(monkeypatch)
    assert simulator.main(["--day", "2019-11-05", "--speed", "0", "--dry-run"]) == 1
    done = _logs(capsys)[-1]
    assert done["msg"] == "empty" and done["sent"] == 0


def test_main_http_mode_posts_c3_batches(monkeypatch, capsys):
    _patch_main(monkeypatch)
    batches = []

    def handler(req):
        body = json.loads(req.content)
        for m in body:
            jsonschema.validate(m, SCHEMA)
        batches.append(body)
        return httpx.Response(202, json={"accepted": len(body)})

    client = httpx.Client(transport=httpx.MockTransport(handler))
    monkeypatch.setattr(simulator, "make_sink", lambda mode, dry, cfg: simulator.HttpSink(
        cfg["collector"]["url"], max_batch=2, client=client))
    assert simulator.main(["--day", "2019-11-01", "--speed", "0", "--mode", "http"]) == 0
    assert [len(b) for b in batches] == [2, 1]
    done = _logs(capsys)[-1]
    assert done["mode"] == "http" and done["delivered"] == 3 and done["http_requests"] == {"202": 2}


def test_main_multi_process_one_day_each(tmp_path, monkeypatch, capsys):
    """Tiến trình thật (spawn), mỗi ngày một tiến trình, dry-run trên file local; max_rate chia đều."""
    path = tmp_path / "2019-Nov.csv"
    path.write_bytes(HEADER + b"\r\n".join(_many_rows(per_day=200)) + b"\r\n")
    monkeypatch.setattr(simulator, "Metrics", _FakeMetrics)
    _FakeMetrics.instances.clear()
    rc = simulator.main(["--day", "2019-11-01..2019-11-03", "--speed", "0", "--max-rate", "3000",
                         "--dry-run", "--file", str(path)])
    assert rc == 0
    logs = _logs(capsys)
    plan = next(l for l in logs if l["msg"] == "plan")
    assert plan["workers"] == 3 and plan["max_rate_per_process"] == 1000
    summary = logs[-1]
    assert summary["msg"] == "summary" and summary["ok"] == 3 and summary["sent"] == 600
    assert set(summary["per_day"]) == {"2019-11-01", "2019-11-02", "2019-11-03"}
    assert all(d["sent"] == 200 for d in summary["per_day"].values())
    days_seen = {s["day"] for s in _FakeMetrics.instances[0].snapshots}
    assert days_seen == {"2019-11-01", "2019-11-02", "2019-11-03"}  # metric từng tiến trình về tiến trình cha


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
    p = producer.EventProducer(overrides={"acks": "1", "enable.idempotence": False})
    assert p._p.conf["enable.idempotence"] is False and p._p.conf["acks"] == "1"
    p.send({"category_id": 2053013555631882655, "brand": "xiaomi"}, key=520088904)
    topic, value, key = calls[0]
    assert topic == "ecom.events.raw" and key == b"520088904"
    assert json.loads(value)["category_id"] == 2053013555631882655
    p.send_raw(b'{"a":1}', b"7")
    assert calls[1] == ("ecom.events.raw", b'{"a":1}', b"7") and p.delivered == 2
