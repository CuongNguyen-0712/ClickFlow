"""demo_audit: sums driver logs across restarts and refuses to guess per-day drops."""
import json

from benchmarks import demo_audit


def _commit(batch, bronze, ignored=0, quarantine=0):
    return "26/12/11 WARN x\n" + json.dumps({"event": "stream_batch_committed", "batch_id": batch, "input_rows": bronze,
        "bronze_inserted": bronze, "quarantine_inserted": quarantine, "duplicates_ignored": ignored,
        "conflicting_event_ids": 0, "errors": {}})


def _dedup(run, batch, dup=0, late=0):
    return "INFO metrics: " + json.dumps({"event": "dedup_progress", "query_id": "q", "run_id": run,
                                          "batch_id": batch, "duplicates_dropped": dup, "late_records_dropped": late})


def _write(tmp_path, name, lines):
    path = tmp_path / name
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return path


def test_two_driver_runs_sum_to_sent(tmp_path):
    a = _write(tmp_path, "a.log", [_commit(0, 0), _dedup("r1", 0), _commit(1, 500), _dedup("r1", 1),
                                   _commit(1, 500), "garbage {not json"])  # dòng lặp cùng batch chỉ tính 1 lần
    b = _write(tmp_path, "b.log", [_commit(2, 300), _dedup("r2", 2)])
    manifest, problems = demo_audit.build(demo_audit.parse_days("2019-11-01..2019-11-02"), 800, [a, b])
    assert problems == []
    assert manifest["evidence"]["totals"]["bronze_inserted"] == 800
    assert [d["event_date"] for d in manifest["days"]] == ["2019-11-01", "2019-11-02"]
    assert all(d["duplicates_dropped"] == d["late_records_dropped"] == d["durable_duplicates_ignored"] == 0
               for d in manifest["days"])
    assert manifest["bronze_path"] == "s3a://lake/bronze/events" and not manifest["source_path"].endswith("/")


def test_refuses_incomplete_or_nonzero_drops(tmp_path):
    a = _write(tmp_path, "a.log", [_commit(0, 700), _dedup("r1", 0, late=3)])
    _, problems = demo_audit.build(demo_audit.parse_days("2019-11-01"), 800, [a])
    assert any("!= sent" in p for p in problems)
    assert any("late_records_dropped" in p for p in problems)


def test_main_writes_only_when_clean(tmp_path):
    good = _write(tmp_path, "g.log", [_commit(0, 10), _dedup("r", 0)])
    out = tmp_path / "m.json"
    assert demo_audit.main(["--days", "2019-11-01", "--sent", "10", "--log", str(good), "--out", str(out)]) == 0
    assert json.loads(out.read_text(encoding="utf-8"))["days"][0]["event_date"] == "2019-11-01"
    out2 = tmp_path / "m2.json"
    assert demo_audit.main(["--days", "2019-11-01", "--sent", "11", "--log", str(good), "--out", str(out2)]) == 1
    assert not out2.exists()
