import pytest
from benchmarks.spark_ingestion_probe import validate_manifest, offset_lag


def test_probe_never_accepts_production_topic_or_reused_unbounded_input():
    valid = {"run_id": "a" * 32, "topic": "clickflow.bench.e2.a", "ids": ["one", "two"],
             "timeout": 300, "bucket": "lake"}
    target, checkpoint = validate_manifest(valid)
    assert target == "s3a://lake/benchmarks/ingestion/" + "a" * 32 + "/bronze"
    assert checkpoint.endswith("/checkpoint")
    for change in ({"topic": "ecom.events.raw"}, {"run_id": "../bronze/events"},
                   {"ids": ["one", "one"]}, {"timeout": 0}, {"bucket": "lake/bronze"}):
        with pytest.raises(ValueError):
            validate_manifest({**valid, **change})


def test_lag_requires_every_partition_and_cannot_hide_inconsistent_offsets():
    progress = [{"sources": [{"endOffset": {"isolated": {"0": 4, "1": 3}}}]}]
    assert offset_lag({"0": 5, "1": 3}, progress, "isolated") == 1
    with pytest.raises(ValueError):
        offset_lag({"0": 5, "1": 3}, [], "isolated")
    with pytest.raises(ValueError):
        offset_lag({"0": 2, "1": 3}, progress, "isolated")
