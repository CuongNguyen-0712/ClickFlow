"""E1: producer throughput matrix with repetitions, compression ratio and the Collector API path.

Groups (one variable at a time around the pipeline.yaml default lz4 / acks=all / linger.ms=20 /
batch.size=256 KiB, except compression x acks which runs as a full grid):

- compression_acks: none/lz4/zstd x acks 1/all (acks=1 explicitly disables idempotence)
- linger:           linger.ms 0 / 5 / 100
- batch:            batch.size 16 KiB / 64 KiB / 1 MiB
- api:              the simulator's HTTP path, batches <= 500 to a dedicated Collector API container
                    (same image, own port) that writes to an isolated topic, never ecom.events.raw

Every repetition uses a new isolated clickflow.bench.* topic (6 partitions, RF3, min.insync 2), sends the
same finite C3 sample, then reads the topic back to its saved end offsets and requires the exact event-ID
multiset. Compression ratio = payload bytes / Kafka log bytes of one replica (kafka-log-dirs, all brokers / RF).

Output: <output>/e1-<run_id>/ with one JSON per run, runs.csv, summary.csv/json/md and producer.log (JSON lines).
"""
import argparse
import csv
import json
import os
import shutil
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

import yaml

from benchmarks.ingestion_common import (consume_snapshot, create_topic, isolated_topic,
    load_sample, finite_timeout, producer_config, publish, publish_application, utc_now, write_json)
from benchmarks.ingestion_runs import record_run
from src.common.config import ROOT, load

PARTITIONS = 6
REPLICATION = 3
BASE = {"compression.type": "lz4", "acks": "all"}
MATRIX = (
    [("compression_acks", f"{c}-acks{a}", {"compression.type": c, "acks": a})
     for c in ("none", "lz4", "zstd") for a in ("1", "all")]
    + [("linger", f"lz4-acksall-linger{v}", {"linger.ms": v}) for v in (0, 5, 100)]
    + [("batch", f"lz4-acksall-batch{v // 1024}k", {"batch.size": v}) for v in (16384, 65536, 1048576)]
)
API_LABEL = "api-batch500"
GROUPS = ("compression_acks", "linger", "batch", "api")
COLLECTOR_IMAGE = "ecom/collector-api:dev"
COLLECTOR_NAME = "clickflow-e1-collector"
COLLECTOR_PORT = 8010


class Log:
    """Print JSON lines and keep them in producer.log."""

    def __init__(self, path):
        self.file = path.open("a", encoding="utf-8")

    def __call__(self, **fields):
        line = json.dumps({"ts": utc_now(), **fields}, ensure_ascii=False, default=str)
        print(line, flush=True)
        self.file.write(line + "\n")
        self.file.flush()

    def close(self):
        self.file.close()


def case_config(pipeline, overrides):
    """producer_config for compression/acks, then linger.ms / batch.size overrides on top of pipeline.yaml."""
    settings = {**BASE, **overrides}
    config = producer_config(pipeline, settings["compression.type"], settings["acks"])
    for key in ("linger.ms", "batch.size"):
        if key in overrides:
            config[key] = overrides[key]
    return config


def parse_log_dirs(output, topic):
    """Bytes of topic's partitions over all brokers from kafka-log-dirs --describe output."""
    document = json.loads(next(line for line in output.splitlines() if line.lstrip().startswith("{")))
    return sum(p["size"] for broker in document["brokers"] for directory in broker["logDirs"]
               for p in directory["partitions"] if p["partition"].rsplit("-", 1)[0] == topic)


def wait_high_watermarks(bootstrap, topic, partitions, expected, timeout=60):
    """Wait until the topic's high watermarks sum to the acknowledged count before the read-back snapshot.

    With acks=1 the leader acknowledges before followers replicate, so right after flush() the high watermark
    can still lag. consume_snapshot saves the high watermarks as end offsets; a lagging snapshot then sees
    records beyond it and reports them as concurrent writes although nothing else wrote to the topic.
    """
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"hw-{topic}", "enable.auto.commit": False})
    deadline = time.monotonic() + timeout
    try:
        while True:
            total = sum(consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
                        for p in range(partitions))
            if total >= expected or time.monotonic() >= deadline:
                return total
            time.sleep(0.2)
    finally:
        consumer.close()


def log_bytes(topic, container="kafka-1"):
    command = ["docker", "compose", "exec", "-T", container, "/opt/kafka/bin/kafka-log-dirs.sh",
               "--bootstrap-server", f"{container}:9092", "--describe", "--topic-list", topic]
    env = {**os.environ, "MSYS_NO_PATHCONV": "1"}
    output = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=120, check=True,
                            env=env).stdout
    return parse_log_dirs(output, topic)


# ---------------------------------------------------------------- Collector API path


def docker(*args, check=True):
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=180, check=check,
                          env={**os.environ, "MSYS_NO_PATHCONV": "1"})


def kafka_network():
    out = docker("inspect", "ecom-kafka-1-1", "--format",
                 "{{range $name, $v := .NetworkSettings.Networks}}{{$name}} {{end}}").stdout.split()
    if not out:
        raise RuntimeError("Kafka container network not found; start the stack first")
    return out[0]


def start_collector(config_dir, topic, pipeline):
    """Dedicated Collector API container (same image) whose kafka.topic is the isolated bench topic."""
    cfg = json.loads(json.dumps(pipeline))
    cfg["kafka"]["topic"] = topic
    if config_dir.exists():
        shutil.rmtree(config_dir)
    shutil.copytree(ROOT / "configs", config_dir)
    (config_dir / "pipeline.yaml").write_text(yaml.safe_dump(cfg, allow_unicode=True, sort_keys=False),
                                              encoding="utf-8")
    docker("rm", "-f", COLLECTOR_NAME, check=False)
    docker("run", "-d", "--rm", "--name", COLLECTOR_NAME, "--network", kafka_network(),
           "-p", f"{COLLECTOR_PORT}:8000", "-v", f"{config_dir.resolve()}:/app/configs:ro",
           "-e", "KAFKA_BOOTSTRAP_SERVERS=" + pipeline["kafka"]["bootstrap_servers_internal"], COLLECTOR_IMAGE)
    import httpx

    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            if httpx.get(f"http://localhost:{COLLECTOR_PORT}/health", timeout=2).status_code == 200:
                return f"http://localhost:{COLLECTOR_PORT}/events"
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    logs = docker("logs", COLLECTOR_NAME, check=False).stdout[-2000:]
    raise RuntimeError(f"Collector API container did not become healthy: {logs}")


def stop_collector():
    docker("rm", "-f", COLLECTOR_NAME, check=False)


def publish_http(events, url, max_batch, timeout):
    """Same HTTP path as simulator --mode http: HttpSink, batches <= max_batch, 202 = Kafka acknowledged."""
    from src.sources.simulator import HttpSink

    sink = HttpSink(url, max_batch=max_batch, linger_s=0.05, timeout_s=min(60, timeout))
    started = time.perf_counter()
    total_bytes = 0
    for event in events:
        payload = json.dumps({**event, "produced_at": utc_now()}, ensure_ascii=False,
                             separators=(",", ":"), allow_nan=False).encode("utf-8")
        total_bytes += len(payload)
        sink.send_raw(payload, str(event["user_id"]).encode())
        if time.perf_counter() - started > timeout:
            raise TimeoutError("HTTP experiment exceeded timeout")
    pending = sink.flush(max(1, timeout - (time.perf_counter() - started)))
    elapsed = time.perf_counter() - started
    if pending or sink.failed or sink.delivered != len(events):
        raise RuntimeError(f"HTTP delivery incomplete: pending={pending}, failed={sink.failed}, "
                           f"delivered={sink.delivered}/{len(events)}; {sink.last_error}")
    return {"engine": "collector-api-http", "delivered": sink.delivered, "elapsed_seconds": elapsed,
            "records_per_second": sink.delivered / elapsed, "mib_per_second": total_bytes / 1048576 / elapsed,
            "bytes": total_bytes, "http_requests": dict(sink.requests), "http_batches": sink.batches,
            "latency_mean_ms": None, "latency_p95_ms": None,
            "acknowledged_ids": [e["event_id"] for e in events]}


# ---------------------------------------------------------------- summary


def summarize(group, label, config, runs):
    ok = [r for r in runs if r["status"] == "passed"]

    def stat(key, fn):
        values = [r["producer"][key] for r in ok if r["producer"].get(key) is not None] if key != "ratio" else \
            [r["compression_ratio"] for r in ok if r.get("compression_ratio")]
        if not values or (fn is statistics.stdev and len(values) < 2):
            return None
        return fn(values)

    return {"group": group, "case": label,
            "compression": config.get("compression.type"), "acks": config.get("acks"),
            "idempotent": config.get("enable.idempotence"), "linger_ms": config.get("linger.ms"),
            "batch_size": config.get("batch.size"), "runs": len(runs), "passed": len(ok),
            "records_per_second_mean": stat("records_per_second", statistics.fmean),
            "records_per_second_sd": stat("records_per_second", statistics.stdev),
            "mib_per_second_mean": stat("mib_per_second", statistics.fmean),
            "mib_per_second_sd": stat("mib_per_second", statistics.stdev),
            "compression_ratio_mean": stat("ratio", statistics.fmean),
            "latency_mean_ms": stat("latency_mean_ms", statistics.fmean),
            "latency_p95_ms": stat("latency_p95_ms", statistics.fmean)}


def _f(value, digits=1):
    return "–" if value is None else f"{value:,.{digits}f}"


def markdown(summary, source, records, repeats, started):
    lines = [f"# E1 — producer throughput ({started})", "",
             f"{records:,} real C3 events from {source['source']} ({source['day']}), {repeats} repetitions per case, "
             f"new isolated topic per repetition ({PARTITIONS} partitions, RF{REPLICATION}, min.insync 2); every "
             "repetition read back to its end offsets with an exact event-ID multiset match.", "",
             "Baseline: lz4, acks=all (idempotent), linger.ms=20, batch.size=256 KiB (configs/pipeline.yaml). "
             "Compression ratio = payload bytes / Kafka log bytes of one replica. Latency = produce() to "
             "acknowledgement while the producer is saturated (includes queueing); end-to-end latency is E3.", "",
             "| Group | Case | records/s (mean ± SD) | MiB/s | Compression ratio | ACK latency mean / p95 (ms) | Passed |",
             "|---|---|---:|---:|---:|---:|---:|"]
    for s in summary:
        rate = "–" if s["records_per_second_mean"] is None else \
            f"{s['records_per_second_mean']:,.0f} ± {_f(s['records_per_second_sd'], 0)}"
        latency = "–" if s["latency_mean_ms"] is None else f"{s['latency_mean_ms']:,.0f} / {s['latency_p95_ms']:,.0f}"
        lines.append(f"| {s['group']} | {s['case']} | {rate} | {_f(s['mib_per_second_mean'])} | "
                     f"{_f(s['compression_ratio_mean'], 2)} | {latency} | {s['passed']}/{s['runs']} |")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------- run


RUN_FIELDS = ["group", "case", "repetition", "status", "topic", "compression", "acks", "idempotent", "linger_ms",
              "batch_size", "records", "elapsed_seconds", "records_per_second", "mib_per_second", "bytes",
              "log_bytes_per_replica", "compression_ratio", "latency_mean_ms", "latency_p95_ms", "error"]


def run(args):
    pipeline = load()
    if args.bootstrap_servers:
        pipeline = {**pipeline, "kafka": {**pipeline["kafka"], "bootstrap_servers": args.bootstrap_servers}}
    bootstrap = pipeline["kafka"]["bootstrap_servers"]
    events, source = load_sample(args.sample, args.day, args.records)
    run_id = uuid.uuid4().hex
    output = Path(args.output) / f"e1-{run_id}"
    output.mkdir(parents=True)
    log = Log(output / "producer.log")
    groups = set(args.groups)
    started = utc_now()
    write_json(output / "environment.json", {"experiment": "E1", "run_id": run_id, "started_at": started,
        "source": source, "records": args.records, "repeats": args.repeats, "groups": sorted(groups),
        "engine": args.engine, "partitions": PARTITIONS, "replication_factor": REPLICATION,
        "pipeline_producer": pipeline["producer"], "matrix": [[g, l, o] for g, l, o in MATRIX]})
    runs_file = (output / "runs.csv").open("w", encoding="utf-8", newline="")
    runs_csv = csv.DictWriter(runs_file, RUN_FIELDS, extrasaction="ignore")
    runs_csv.writeheader()
    cases = [(g, l, case_config(pipeline, o)) for g, l, o in MATRIX if g in groups]
    if "api" in groups:
        cases.append(("api", API_LABEL, {"engine": "collector-api", "max_batch": min(pipeline["collector"]["max_batch"], 500)}))
    summary = []
    try:
        for group, label, config in cases:
            runs = []
            for repetition in range(1, args.repeats + 1):
                topic = isolated_topic("e1", f"{run_id}-{label}", PARTITIONS, repetition)
                result = {"experiment": "E1", "run_id": run_id, "group": group, "case": label,
                          "repetition": repetition, "recorded_at": utc_now(), "source": source, "topic": topic,
                          "config": config, "status": "failed"}
                try:
                    create_topic(bootstrap, topic, PARTITIONS)
                    if group == "api":
                        url = start_collector(output / ".collector-config", topic, pipeline)
                        try:
                            measured = publish_http(events, url, config["max_batch"], args.timeout)
                        finally:
                            stop_collector()
                    else:
                        engine = publish_application if args.engine == "application" else publish
                        measured = engine(events, topic, config, timeout=args.timeout)
                    ids = measured.pop("acknowledged_ids")
                    result["producer"] = measured
                    result["high_watermark_total"] = wait_high_watermarks(bootstrap, topic, PARTITIONS, len(ids))
                    result["reconciliation"] = consume_snapshot(bootstrap, topic, PARTITIONS, ids,
                                                                timeout=args.timeout)
                    if not result["reconciliation"]["matched"]:
                        raise RuntimeError("Kafka event-ID reconciliation failed")
                    per_replica = log_bytes(topic) / REPLICATION
                    result["log_bytes_per_replica"] = per_replica
                    result["compression_ratio"] = measured["bytes"] / per_replica if per_replica else None
                    result["status"] = "passed"
                except Exception as error:  # record and continue; the case is reported as partially passed
                    result["error"] = f"{type(error).__name__}: {error}"
                write_json(output / f"{label}-r{repetition}.json", result)
                runs.append(result)
                producer = result.get("producer", {})
                row = {"group": group, "case": label, "repetition": repetition, "status": result["status"],
                       "topic": topic, "compression": config.get("compression.type"), "acks": config.get("acks"),
                       "idempotent": config.get("enable.idempotence"), "linger_ms": config.get("linger.ms"),
                       "batch_size": config.get("batch.size"), "records": len(events), **producer,
                       "log_bytes_per_replica": result.get("log_bytes_per_replica"),
                       "compression_ratio": result.get("compression_ratio"), "error": result.get("error")}
                runs_csv.writerow(row)
                runs_file.flush()
                if result["status"] == "passed":
                    artifact = (output / f"{label}-r{repetition}.json").resolve()
                    if artifact.is_relative_to(ROOT.resolve()):
                        artifact = artifact.relative_to(ROOT.resolve()).as_posix()  # repo-relative for the shared CSV
                    record_run("E1", {"case": label}, events=producer.get("delivered", len(events)),
                               throughput_eps=producer["records_per_second"],
                               latency_p95_ms=producer.get("latency_p95_ms"), run_id=run_id,
                               artifact=artifact, path=Path(args.output) / "ingestion_runs.csv")
                log(event="e1_run", **{k: row.get(k) for k in RUN_FIELDS})
            summary.append(summarize(group, label, config, runs))
            log(event="e1_case", **summary[-1])
    finally:
        runs_file.close()
        if summary:
            with (output / "summary.csv").open("w", encoding="utf-8", newline="") as target:
                writer = csv.DictWriter(target, fieldnames=list(summary[0]))
                writer.writeheader()
                writer.writerows(summary)
            write_json(output / "summary.json", {"experiment": "E1", "run_id": run_id, "source": source,
                "records": args.records, "repeats": args.repeats, "cases": summary})
            (output / "summary.md").write_text(markdown(summary, source, args.records, args.repeats, started),
                                               encoding="utf-8")
        shutil.rmtree(output / ".collector-config", ignore_errors=True)
        log(event="e1_done", output=str(output), cases=len(summary))
        log.close()
    print(f"Evidence: {output}", flush=True)
    if any(s["passed"] < s["runs"] for s in summary):
        raise RuntimeError("Some E1 repetitions failed; see runs.csv")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sample", type=Path, default=ROOT / "data/sample/events_sample_100k.csv")
    parser.add_argument("--day", default="2019-11-01")
    parser.add_argument("--records", type=int, default=100000)
    parser.add_argument("--repeats", type=int, default=3, help="repetitions per case (E1 requires >= 3)")
    parser.add_argument("--groups", nargs="+", choices=GROUPS, default=list(GROUPS))
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--engine", choices=["client", "application"], default="client")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/results")
    args = parser.parse_args()
    try:
        finite_timeout(args.timeout)
    except ValueError as error:
        parser.error(str(error))
    if args.repeats < 1:
        parser.error("--repeats must be >= 1")
    try:
        run(args)
    except (Exception, KeyboardInterrupt) as error:
        print(json.dumps({"experiment": "E1", "status": "failed", "error": f"{type(error).__name__}: {error}"}),
              file=sys.stderr, flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    main()
