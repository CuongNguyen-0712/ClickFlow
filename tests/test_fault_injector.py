"""fault_injector: bản ghi hỏng phủ luật 1–4 với đúng error_reason, bản ghi trùng giữ event_id, seed tái lập,
manifest đối soát. Không cần Kafka/MinIO/Spark."""
import json

import jsonschema
import pytest

from src.sources import fault_injector as fi
from src.sources import simulator
from tests.test_simulator import HEADER, SCHEMA, TS, _many_rows

DAY = "2019-11-01"
BASE = {"event_time": "2019-11-01T00:00:02Z", "event_type": "view", "product_id": 1003461,
        "category_id": 2053013555631882655, "category_code": "electronics.smartphone", "brand": "xiaomi",
        "price": 489.07, "user_id": 520088904, "user_session": "4d3b30da-a5e4-49df-b1a8-ba5943f1dd33",
        "event_id": "a" * 32, "source_file": "2019-Nov.csv"}


def _open(d=BASE):
    return fi._encode(d)


def _done(body):
    return simulator.finish(body, TS).decode()


def _classifier():
    """classify_payload của Storage (TV3, C5) nếu nhánh hiện tại đã có; chưa có thì bỏ qua test đối chiếu."""
    try:
        from src.storage.quality_rules import classify_payload
    except ImportError:
        return None
    return classify_payload


def test_open_body_roundtrip_matches_simulator_format():
    body = _open()
    assert body.endswith(b'"produced_at":"')
    msg = json.loads(_done(body))
    jsonschema.validate(msg, SCHEMA)
    assert fi._decode(body) == BASE


@pytest.mark.parametrize("kind", fi.KINDS)
def test_each_kind_breaks_exactly_its_rule(kind):
    bad, eid = fi.corrupt(_open(), kind, DAY)
    assert eid == fi.fault_id(BASE["event_id"], kind) != BASE["event_id"]
    text = _done(bad)
    if kind == "malformed_json":
        with pytest.raises(json.JSONDecodeError):
            json.loads(text)
        assert eid in text  # vẫn tìm được trong quarantine.payload
        return
    msg = json.loads(text)
    assert msg["event_id"] == eid
    changed = {k for k in BASE if k != "event_id" and msg[k] != BASE[k]}
    expected = {"event_time_null": {"event_time"}, "event_time_out_of_range": {"event_time"},
                "unknown_event_type": {"event_type"}, "null_product_id": {"product_id"},
                "null_user_id": {"user_id"}, "negative_price": {"price"}}[kind]
    assert changed == expected
    if kind == "event_time_out_of_range":
        assert msg["event_time"] == "2020-11-01T00:00:02Z"
    if kind == "negative_price":
        assert msg["price"] == -489.07


@pytest.mark.parametrize("kind", fi.KINDS)
def test_kinds_hit_expected_c5_reason(kind):
    classify = _classifier()
    if classify is None:
        pytest.skip("src.storage.quality_rules.classify_payload chưa có trên nhánh này")
    bad, _ = fi.corrupt(_open(), kind, DAY)
    assert classify(_done(bad))[1] == fi.EXPECTED_REASON[kind]
    assert classify(_done(_open()))[1] is None  # bản gốc hợp lệ: bản trùng vào bronze rồi bị luật 5 loại


def test_corrupt_from_dirty_source_still_single_violation():
    dirty = {**BASE, "price": None, "category_id": None, "user_session": "not-a-uuid", "event_type": "click"}
    for kind in fi.KINDS[1:]:
        msg = json.loads(_done(fi.corrupt(_open(dirty), kind, DAY)[0]))
        assert type(msg["category_id"]) is int and msg["user_session"] is None
        assert kind == "unknown_event_type" or msg["event_type"] == "view"
    assert not fi.looks_valid(dirty, DAY) and fi.looks_valid(BASE, DAY)


def _run(n=20_000, seed=42, day=DAY, ratio=0.01, **kw):
    inj = fi.FaultInjector(day, "2019-Nov.csv", ratio, ratio, seed, **kw)
    out = []
    for i in range(n):
        body = _open({**BASE, "event_id": f"{i:032x}", "event_time": f"{day}T00:00:00Z"})
        out.append(inj.after(body, b"520088904"))
    return inj, out


def test_ratios_and_all_kinds_covered():
    inj, _ = _run()
    s = inj.summary()
    assert 150 <= s["corrupt"] <= 250 and 150 <= s["duplicate"] <= 250  # 1% của 20k ≈ 200
    assert all(v > 0 for v in s["by_kind"].values())
    assert set(s["by_reason"]) == {"parse_error", "bad_event_time", "bad_event_type", "missing_id", "negative_price"}


def test_duplicate_resends_same_body_and_key():
    inj, out = _run()
    dups = [(b, k) for extras in out for kind, b, k in extras if kind == "duplicate"]
    assert dups and all(k == b"520088904" for _, k in dups)
    ids = [json.loads(_done(b))["event_id"] for b, _ in dups]
    assert ids == inj.duplicate_ids


def test_seed_reproducible_and_independent_of_order():
    a, out_a = _run(seed=7)
    b, out_b = _run(seed=7)
    c, _ = _run(seed=8)
    assert out_a == out_b and a.manifest()["event_ids"] == b.manifest()["event_ids"]
    assert a.manifest()["event_ids"] != c.manifest()["event_ids"]
    # ngày khác dùng RNG khác, nhưng chạy ngày 02 trước hay sau ngày 01 không đổi kết quả ngày 01
    _run(seed=7, day="2019-11-02")
    again, _ = _run(seed=7)
    assert again.manifest()["event_ids"] == a.manifest()["event_ids"]


def test_http_mode_only_duplicates():
    inj = fi.FaultInjector.from_config({"enabled": True, "corrupt_ratio": 0.5, "duplicate_ratio": 0.5},
                                       DAY, "2019-Nov.csv", mode="http")
    for i in range(200):
        inj.after(_open(), b"1")
    s = inj.summary()
    assert s["corrupt"] == 0 and s["duplicate"] > 0
    assert fi.FaultInjector.from_config({"enabled": False}, DAY, "2019-Nov.csv") is None


def test_manifest_counts_add_up(tmp_path):
    inj, _ = _run(n=5_000)
    path = inj.write_manifest(str(tmp_path))
    m = json.loads(open(path, encoding="utf-8").read())
    assert path.endswith("faults_2019-11-01_seed42.json")
    assert m["source_events"] == 5_000 and m["complete"] is True
    assert m["messages_sent"] == 5_000 + m["injected"]["corrupt"] + m["injected"]["duplicate"]
    assert sum(m["injected"]["by_kind"].values()) == m["injected"]["corrupt"]
    assert sum(m["injected"]["by_reason"].values()) == m["injected"]["corrupt"]
    assert {k: len(v) for k, v in m["event_ids"]["corrupt"].items()} == m["injected"]["by_kind"]
    assert len(m["event_ids"]["duplicate"]) == m["expected"]["duplicates_dropped"]
    assert m["expected"]["bronze_rows"] == 5_000


def test_replay_day_sends_faults_and_writes_manifest(tmp_path, monkeypatch):
    """Đường simulator thật (file local, sink giả): đếm message theo loại khớp manifest."""
    path = tmp_path / "2019-Nov.csv"
    path.write_bytes(HEADER + b"\r\n".join(_many_rows(days=(DAY,), per_day=3000)) + b"\r\n")
    sent = []

    class Sink(simulator.DrySink):
        def send_raw(self, payload, key):
            sent.append(payload)
            super().send_raw(payload, key)

    monkeypatch.setattr(simulator, "make_sink", lambda mode, dry, cfg: Sink())
    monkeypatch.setattr(simulator, "_report", None)
    faults = {"enabled": True, "corrupt_ratio": 0.02, "duplicate_ratio": 0.02, "seed": 1,
              "manifest_dir": str(tmp_path / "m")}
    r = simulator.replay_day(day=DAY, file=str(path), speed=0, max_rate=1e9, log_interval=60, faults=faults)
    assert r["ok"] and r["sent"] == 3000
    m = json.loads(open(r["faults"]["manifest"], encoding="utf-8").read())
    assert len(sent) == m["messages_sent"] == 3000 + r["injected"]
    ids, bad = [], 0
    for p in sent:
        try:
            ids.append(json.loads(p)["event_id"])
        except json.JSONDecodeError:
            bad += 1
    assert bad == m["injected"]["by_kind"]["malformed_json"]
    assert len(ids) - len(set(ids)) == m["injected"]["duplicate"]  # trùng = cùng event_id
    corrupt_ids = {e for v in m["event_ids"]["corrupt"].values() for e in v}
    assert len(corrupt_ids) == m["injected"]["corrupt"]
    # chạy lại cùng seed: cùng manifest (trừ created_at)
    sent.clear()
    r2 = simulator.replay_day(day=DAY, file=str(path), speed=0, max_rate=1e9, log_interval=60, faults=faults)
    m2 = json.loads(open(r2["faults"]["manifest"], encoding="utf-8").read())
    assert {**m, "created_at": None} == {**m2, "created_at": None}
