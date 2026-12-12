import pytest
from benchmarks.spark_ingestion_probe import validate_manifest, offset_lag, record_progress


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


def test_empty_initial_progress_does_not_hide_later_data_in_same_batch_id():
    seen, progress = set(), []
    assert record_progress({"batchId": 0, "numInputRows": 0}, seen, progress) == 0
    assert record_progress({"batchId": 0, "numInputRows": 10}, seen, progress) == 10
    assert record_progress({"batchId": 0, "numInputRows": 10}, seen, progress) == 0
    assert len(progress) == 1


def test_compose_adapter_keeps_explicit_env_file_and_project():
    from benchmarks.spark_probe_host import compose_command
    command = compose_command("docker-compose.yml", "isolated-project", ".env.example")
    assert command[command.index("--project-name") + 1] == "isolated-project"
    assert command[command.index("--env-file") + 1].endswith(".env.example")
