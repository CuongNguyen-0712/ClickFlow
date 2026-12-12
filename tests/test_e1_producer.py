"""E1 matrix, config overrides, log-dir parsing and summary without Kafka."""
import json

import pytest

from benchmarks import e1_producer as e1
from src.common.config import load


def test_matrix_covers_required_variables():
    groups = {}
    for group, label, overrides in e1.MATRIX:
        groups.setdefault(group, []).append(overrides)
    pairs = {(o["compression.type"], o["acks"]) for o in groups["compression_acks"]}
    assert pairs == {(c, a) for c in ("none", "lz4", "zstd") for a in ("1", "all")}
    assert [o["linger.ms"] for o in groups["linger"]] == [0, 5, 100]
    assert [o["batch.size"] for o in groups["batch"]] == [16384, 65536, 1048576]
    labels = [label for _, label, _ in e1.MATRIX] + [e1.API_LABEL]
    assert len(labels) == len(set(labels))
    assert all(label.replace("-", "").isalnum() for label in labels)  # hợp lệ trong tên topic


@pytest.mark.parametrize("group,label,overrides", e1.MATRIX)
def test_case_config_changes_only_its_variable(group, label, overrides):
    pipeline = load()
    config = e1.case_config(pipeline, overrides)
    base = pipeline["producer"]
    assert config["compression.type"] == overrides.get("compression.type", "lz4")
    assert config["acks"] == overrides.get("acks", "all")
    assert config["enable.idempotence"] is (config["acks"] == "all")
    assert config["linger.ms"] == overrides.get("linger.ms", base["linger.ms"])
    assert config["batch.size"] == overrides.get("batch.size", base["batch.size"])


def test_parse_log_dirs_sums_only_topic_partitions_over_brokers():
    doc = {"version": 1, "brokers": [
        {"broker": b, "logDirs": [{"logDir": "/tmp/kafka-logs", "error": None, "partitions": [
            {"partition": "clickflow.bench.e1.x-0", "size": 100, "offsetLag": 0, "isFuture": False},
            {"partition": "clickflow.bench.e1.x-1", "size": 50, "offsetLag": 0, "isFuture": False},
            {"partition": "clickflow.bench.e1.x-10-0", "size": 999, "offsetLag": 0, "isFuture": False},
        ]}]} for b in (1, 2, 3)]}
    out = "Querying brokers for log directories information\nReceived ... from brokers 1,2,3\n" + json.dumps(doc)
    assert e1.parse_log_dirs(out, "clickflow.bench.e1.x") == 450


def _run(rate, ratio, status="passed"):
    return {"status": status, "compression_ratio": ratio,
            "producer": {"records_per_second": rate, "mib_per_second": rate / 3000,
                         "latency_mean_ms": 10.0, "latency_p95_ms": 20.0}}


def test_summarize_mean_sd_and_failed_runs_excluded():
    s = e1.summarize("linger", "lz4-acksall-linger5", {"compression.type": "lz4", "acks": "all",
                     "enable.idempotence": True, "linger.ms": 5, "batch.size": 262144},
                     [_run(100.0, 3.0), _run(200.0, 4.0), _run(9999.0, 9.0, status="failed")])
    assert (s["runs"], s["passed"]) == (3, 2)
    assert s["records_per_second_mean"] == 150.0
    assert s["records_per_second_sd"] == pytest.approx(70.7107, rel=1e-4)
    assert s["compression_ratio_mean"] == 3.5
    md = e1.markdown([s], {"source": "events_sample_100k.csv", "day": "2019-11-01"}, 100000, 3, "t")
    assert "| linger | lz4-acksall-linger5 | 150 ± 71 |" in md and "| 3.50 |" in md and "| 2/3 |" in md


def test_summarize_single_run_has_no_sd():
    s = e1.summarize("api", e1.API_LABEL, {}, [_run(100.0, None)])
    assert s["records_per_second_sd"] is None and s["compression_ratio_mean"] is None
