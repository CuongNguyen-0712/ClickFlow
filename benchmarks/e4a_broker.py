"""E4a: stop one broker under paced load, restore it and audit Kafka plus isolated Delta."""
import argparse
import json
import math
import os
import sys
import time
import uuid
from collections import Counter
from pathlib import Path

from benchmarks.ingestion_common import (consume_snapshot, create_topic, isolated_topic, load_sample,
    finite_timeout, producer_config, publish, utc_now, write_json)
from benchmarks.spark_ingestion_probe import offset_lag
from benchmarks.spark_probe_host import SparkProbe, compose_command, compose_run
from src.common.config import ROOT, load


def validate_load_window(records, stop_after, rate, outage_seconds):
    if (not math.isfinite(rate) or not math.isfinite(outage_seconds)
            or not 0 < stop_after < records or rate <= 0 or outage_seconds <= 0
            or records <= stop_after + rate * (outage_seconds + 5)):
        raise ValueError("Load must continue through the broker outage and at least five recovery seconds")


class BrokerOutage:
    def __init__(self, compose, broker, stop_after, duration, *, run=compose_run, clock=time.monotonic):
        if broker not in ("kafka-1", "kafka-2", "kafka-3"):
            raise ValueError("Only one named Kafka broker may be stopped")
        self.compose, self.broker, self.stop_after, self.duration = compose, broker, stop_after, duration
        self.run, self.clock = run, clock
        self.injected = self.needs_restore = False
        self.stopped_at = self.restarted_at = None
        self.actual_outage_seconds = None
        self.events = []

    def phase(self):
        return "outage" if self.needs_restore else "after" if self.injected else "before"

    def require_running(self):
        if not self.run(self.compose, "ps", "--status", "running", "-q", self.broker).stdout.strip():
            raise RuntimeError("Target broker must be running before the experiment")

    def advance(self, index):
        if not self.injected and index >= self.stop_after:
            self.injected = self.needs_restore = True
            self.events.append({"event": "stop_requested", "at": utc_now(), "index": index})
            print(json.dumps(self.events[-1]), flush=True)
            self.run(self.compose, "stop", "--timeout", "1", self.broker)
            self.stopped_at = self.clock()
            self.events.append({"event": "stopped", "at": utc_now()})
        if self.needs_restore and self.stopped_at is not None and self.clock() - self.stopped_at >= self.duration:
            self.restore()
        return self.phase()

    def restore(self):
        if self.needs_restore:
            self.run(self.compose, "start", self.broker)
            self.restarted_at = self.clock()
            if self.stopped_at is not None:
                self.actual_outage_seconds = self.restarted_at - self.stopped_at
            self.needs_restore = False
            self.events.append({"event": "restart_requested", "at": utc_now()})


def run(args):
    from confluent_kafka.admin import AdminClient

    finite_timeout(args.timeout)
    validate_load_window(args.records, args.stop_after, args.rate, args.outage_seconds)
    compose = compose_command(args.compose_file, args.project, args.env_file)
    for service in ("kafka-1", "kafka-2", "kafka-3", "spark-master"):
        if not compose_run(compose, "ps", "--status", "running", "-q", service).stdout.strip():
            raise RuntimeError(f"Required service is not running in this project: {service}")
    pipeline = load()
    if args.bootstrap_servers:
        pipeline = {**pipeline, "kafka": {**pipeline["kafka"], "bootstrap_servers": args.bootstrap_servers}}
    events, source = load_sample(args.sample, args.day, args.records)
    run_id = uuid.uuid4().hex
    topic = isolated_topic("e4a", run_id, 6, 1)
    output = Path(args.output) / f"e4a-{run_id}"
    output.mkdir(parents=True)
    config = producer_config(pipeline, "lz4", "all")
    result = {"experiment": "E4a", "run_id": run_id, "topic": topic, "source": source,
              "project": args.project, "broker": args.broker, "config": config,
              "rate_limit": args.rate, "outage_seconds": args.outage_seconds, "status": "failed"}
    outage = BrokerOutage(compose, args.broker, args.stop_after, args.outage_seconds)
    probe = None
    failure = None
    submitted_phases = {}
    ack_counts = Counter()
    ack_examples = []
    observations = []
    admin = AdminClient({"bootstrap.servers": config["bootstrap.servers"]})
    last_observation = 0
    recovery_observed = None

    def observe_recovery():
        nonlocal last_observation, recovery_observed
        if outage.restarted_at is None or recovery_observed is not None:
            return
        now = time.monotonic()
        if now - last_observation < 1:
            return
        last_observation = now
        metadata = admin.list_topics(topic, timeout=3).topics[topic]
        sizes = {str(p): len(item.isrs) for p, item in metadata.partitions.items()}
        observations.append({"at": utc_now(), "isr_sizes": sizes})
        if sizes and all(size == 3 for size in sizes.values()):
            recovery_observed = time.monotonic() - outage.restarted_at

    def before_send(index, acknowledged):
        phase = outage.advance(index)
        submitted_phases[events[index]["event_id"]] = phase
        observe_recovery()

    def on_ack(event_id, elapsed):
        phase = outage.phase()
        ack_counts[phase] += 1
        if phase == "outage" and submitted_phases[event_id] == "outage":
            ack_counts["new_events_acknowledged_during_outage"] += 1
            if len(ack_examples) < 20:
                ack_examples.append({"event_id": event_id, "elapsed_seconds": elapsed})

    try:
        outage.require_running()
        create_topic(config["bootstrap.servers"], topic, 6)
        manifest = {"run_id": run_id, "topic": topic, "ids": [e["event_id"] for e in events],
                    "timeout": args.timeout, "bucket": os.environ.get("LAKE_BUCKET") or pipeline["lake"]["bucket"]}
        probe = SparkProbe(compose, manifest, output / "spark").start()
        probe.wait_ready()
        result["producer"] = publish(events, topic, config, timeout=args.timeout, rate=args.rate,
                                      before_send=before_send, on_ack=on_ack)
        ids = result["producer"].pop("acknowledged_ids")
        outage.restore()
        deadline = time.monotonic() + 120
        while recovery_observed is None and time.monotonic() < deadline:
            observe_recovery()
            time.sleep(.5)
        if recovery_observed is None:
            raise TimeoutError("Three-replica ISR did not recover")
        if outage.actual_outage_seconds is None or outage.actual_outage_seconds < args.outage_seconds:
            raise RuntimeError("Actual broker outage was shorter than the requested window")
        result["actual_outage_seconds"] = outage.actual_outage_seconds
        if ack_counts["new_events_acknowledged_during_outage"] < 1:
            raise RuntimeError("No proof of new events acknowledged while the broker was stopped")
        result["kafka_reconciliation"] = consume_snapshot(
            config["bootstrap.servers"], topic, 6, ids, timeout=args.timeout)
        result["bronze"] = probe.finish()
        result["final_offset_lag"] = offset_lag(result["kafka_reconciliation"]["end_offsets"],
                                               result["bronze"]["progress"], topic)
        if not result["kafka_reconciliation"]["matched"] or result["final_offset_lag"]:
            raise RuntimeError("Kafka/bronze offset or ID audit failed")
        result["recovery_observed_seconds_after_restart"] = recovery_observed
        result["acknowledgements_by_phase"] = dict(ack_counts)
        result["new_ack_examples_during_outage"] = ack_examples
        result["status"] = "passed"
    except BaseException as error:
        failure = error
        result["error"] = f"{type(error).__name__}: {error}"
    finally:
        cleanup_errors = []
        for cleanup in (outage.restore, probe.close if probe is not None else lambda: None):
            try:
                cleanup()
            except BaseException as error:
                cleanup_errors.append(f"{type(error).__name__}: {error}")
        if cleanup_errors:
            result["cleanup_errors"] = cleanup_errors
            result["status"] = "failed"
        result["fault_events"] = outage.events
        result["isr_observations"] = observations
        try:
            logs = compose_run(compose, "logs", "--no-color", "--tail", "200", args.broker, check=False)
            (output / "broker-tail.log").write_text(logs.stdout + logs.stderr, encoding="utf-8")
        except Exception as error:
            result["log_error"] = f"{type(error).__name__}: {error}"
        write_json(output / "result.json", result)
    print(f"Evidence: {output}; status={result['status']}", flush=True)
    if failure is not None:
        raise failure
    if result["status"] != "passed":
        raise RuntimeError("Experiment cleanup failed")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-file", type=Path, required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--broker", choices=["kafka-1", "kafka-2", "kafka-3"], default="kafka-2")
    parser.add_argument("--sample", type=Path, default=ROOT / "data/sample/events_sample_100k.csv")
    parser.add_argument("--day", default="2019-11-01")
    parser.add_argument("--records", type=int, default=30000)
    parser.add_argument("--stop-after", type=int, default=1000)
    parser.add_argument("--rate", type=float, default=200)
    parser.add_argument("--outage-seconds", type=float, default=120)
    parser.add_argument("--timeout", type=float, default=900)
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/results")
    args = parser.parse_args()
    try:
        run(args)
    except (Exception, KeyboardInterrupt) as error:
        print(f"E4a failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
