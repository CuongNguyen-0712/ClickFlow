"""E2: 1/3/6/12 Kafka partitions x 1/2 Spark workers, at least three finite C3 trials."""
import argparse
import csv
import json
import math
import os
import statistics
import sys
import time
import uuid
from collections import defaultdict
from pathlib import Path
from urllib.request import urlopen

from benchmarks.ingestion_common import (consume_snapshot, create_topic, isolated_topic, load_sample,
    finite_timeout, producer_config, publish, utc_now, write_json)
from benchmarks.spark_ingestion_probe import offset_lag
from benchmarks.spark_probe_host import SparkProbe, compose_command, compose_run
from src.common.config import ROOT, load


class WorkerLayout:
    def __init__(self, compose, ui_url, *, run=compose_run, fetch=None):
        self.compose, self.run, self.ui_url = compose, run, ui_url
        self.fetch = fetch or self._fetch
        self.was_running = bool(run(compose, "ps", "--status", "running", "-q",
                                    "spark-worker-2").stdout.strip())
        self.running = self.was_running
        self.snapshots = []

    def _fetch(self):
        with urlopen(self.ui_url, timeout=5) as response:
            return json.loads(response.read(1024 * 1024))

    def set_workers(self, count):
        if count not in (1, 2):
            raise ValueError("Only one or two Spark workers are supported")
        wanted = count == 2
        if wanted != self.running:
            self.running = wanted
            self.run(self.compose, "start" if wanted else "stop", "spark-worker-2")
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            snapshot = self.fetch()
            alive = snapshot.get("aliveworkers")
            if alive is None:
                alive = sum(worker["state"] == "ALIVE" for worker in snapshot["workers"])
            if alive == count:
                self.snapshots.append({"at": utc_now(), "requested_workers": count, "master": snapshot})
                return
            time.sleep(1)
        raise TimeoutError(f"Spark master did not observe exactly {count} workers")

    def restore(self):
        # A transport error may follow a successful mutation; never trust cached state here.
        self.run(self.compose, "start" if self.was_running else "stop", "spark-worker-2")
        self.running = self.was_running
        self.set_workers(2 if self.was_running else 1)


def summarize(trials, repetitions):
    groups = defaultdict(list)
    for trial in trials:
        if (trial["status"] != "passed" or trial["final_offset_lag"] != 0
                or not math.isfinite(trial["bronze_records_per_second"])
                or trial["bronze_records_per_second"] <= 0):
            raise ValueError("Only verified finite bronze measurements may enter the summary")
        groups[trial["partitions"], trial["workers"]].append(trial)
    if set(groups) != {(p, w) for p in (1, 3, 6, 12) for w in (1, 2)}:
        raise ValueError("Missing E2 matrix configurations")
    summary = []
    for (partitions, workers), values in sorted(groups.items()):
        if repetitions < 3 or len(values) != repetitions or {v["repetition"] for v in values} != set(range(1, repetitions + 1)):
            raise ValueError("Each E2 configuration needs at least three distinct successful repetitions")
        rates = [value["bronze_records_per_second"] for value in values]
        summary.append({"partitions": partitions, "workers": workers, "repetitions": repetitions,
            "mean_bronze_records_per_second": statistics.mean(rates),
            "stdev_bronze_records_per_second": statistics.stdev(rates)})
    return summary


def plot_summary(summary, output):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    figure, axis = plt.subplots(figsize=(8, 4.5), layout="constrained")
    for workers, offset, color in ((1, -.18, "#326ca8"), (2, .18, "#cc7a27")):
        values = sorted((row for row in summary if row["workers"] == workers), key=lambda row: row["partitions"])
        axis.bar([x + offset for x in range(4)],
            [row["mean_bronze_records_per_second"] for row in values], width=.36,
            yerr=[row["stdev_bronze_records_per_second"] for row in values],
            capsize=4, color=color, label=f"{workers} Spark worker(s)")
    axis.set_xticks(range(4), ["1", "3", "6", "12"])
    axis.set_xlabel("Kafka partitions")
    axis.set_ylabel("Verified Delta rows / second")
    axis.set_title("E2: finite C3 query, including stream startup (mean ± sample SD)")
    axis.legend()
    figure.savefig(Path(output) / "bronze-throughput.png", dpi=180)
    figure.savefig(Path(output) / "bronze-throughput.svg")
    plt.close(figure)


def run(args):
    import matplotlib  # Fail before changing workers if chart dependency is unavailable.

    finite_timeout(args.timeout)
    if not 3 <= args.repetitions <= 10:
        raise ValueError("repetitions must be 3..10")
    compose = compose_command(args.compose_file, args.project, args.env_file)
    for service in ("kafka-1", "kafka-2", "kafka-3", "spark-master", "spark-worker-1"):
        if not compose_run(compose, "ps", "--status", "running", "-q", service).stdout.strip():
            raise RuntimeError(f"Required service is not running: {service}")
    events, source = load_sample(args.sample, args.day, args.records)
    pipeline = load()
    if args.bootstrap_servers:
        pipeline = {**pipeline, "kafka": {**pipeline["kafka"], "bootstrap_servers": args.bootstrap_servers}}
    config = producer_config(pipeline, "lz4", "all")
    run_id = uuid.uuid4().hex
    output = Path(args.output) / f"e2-{run_id}"
    output.mkdir(parents=True)
    trials = []
    layout = WorkerLayout(compose, args.spark_ui_url)
    run_result = {"experiment": "E2", "run_id": run_id, "source": source, "project": args.project,
                  "producer_config": config, "measurement": "finite_valid_C3_query_including_stream_startup",
                  "status": "failed"}
    try:
        for workers in (1, 2):
            layout.set_workers(workers)
            for partitions in (1, 3, 6, 12):
                for repetition in range(1, args.repetitions + 1):
                    case_id = uuid.uuid4().hex
                    label = f"p{partitions}-w{workers}-r{repetition}"
                    case_output = output / label
                    case_output.mkdir()
                    topic = isolated_topic("e2", run_id + f"-w{workers}", partitions, repetition)
                    result = {"experiment": "E2", "run_id": run_id, "case_id": case_id, "case": label,
                              "partitions": partitions, "workers": workers, "repetition": repetition,
                              "topic": topic, "status": "failed"}
                    probe = None
                    try:
                        result["topic_readiness"] = create_topic(config["bootstrap.servers"], topic, partitions)
                        measured = publish(events, topic, config, timeout=args.timeout,
                                           expected_partitions=partitions)
                        ids = measured.pop("acknowledged_ids")
                        result["producer"] = measured
                        result["kafka_reconciliation"] = consume_snapshot(
                            config["bootstrap.servers"], topic, partitions, ids, timeout=args.timeout)
                        manifest = {"run_id": case_id, "topic": topic, "ids": ids,
                            "partitions": partitions, "timeout": args.timeout,
                            "bucket": os.environ.get("LAKE_BUCKET") or pipeline["lake"]["bucket"]}
                        probe = SparkProbe(compose, manifest, case_output / "spark", workers=workers).start()
                        result["bronze"] = probe.finish()
                        result["final_offset_lag"] = offset_lag(result["kafka_reconciliation"]["end_offsets"],
                                                               result["bronze"]["progress"], topic)
                        result["initial_offset_backlog"] = sum(result["kafka_reconciliation"]["end_offsets"].values())
                        if not result["kafka_reconciliation"]["matched"] or result["final_offset_lag"]:
                            raise RuntimeError("Kafka/Delta reconciliation failed")
                        result["status"] = "passed"
                        trials.append({"case": label, "partitions": partitions, "workers": workers,
                            "repetition": repetition, "status": "passed",
                            "bronze_records_per_second": result["bronze"]["bronze_records_per_second"],
                            "bronze_elapsed_seconds": result["bronze"]["elapsed_seconds"],
                            "final_offset_lag": result["final_offset_lag"],
                            "initial_offset_backlog": result["initial_offset_backlog"]})
                        print(json.dumps(trials[-1]), flush=True)
                    except BaseException as error:
                        result["error"] = f"{type(error).__name__}: {error}"
                        raise
                    finally:
                        if probe is not None:
                            probe.close()
                        write_json(case_output / "result.json", result)
        summary = summarize(trials, args.repetitions)
        for name, rows in (("trials.csv", trials), ("summary.csv", summary)):
            with (output / name).open("w", encoding="utf-8", newline="") as target:
                writer = csv.DictWriter(target, fieldnames=list(rows[0]))
                writer.writeheader()
                writer.writerows(rows)
        plot_summary(summary, output)
        run_result["summary"] = summary
        run_result["status"] = "passed"
    except BaseException as error:
        run_result["error"] = f"{type(error).__name__}: {error}"
        raise
    finally:
        try:
            layout.restore()
        except BaseException as error:
            run_result["status"] = "failed"
            run_result["cleanup_error"] = f"{type(error).__name__}: {error}"
            raise
        finally:
            run_result["trials"] = trials
            run_result["worker_snapshots"] = layout.snapshots
            write_json(output / "summary.json", run_result)
    print(f"Evidence: {output}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--compose-file", type=Path, required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--spark-ui-url", default="http://localhost:8090/json/")
    parser.add_argument("--sample", type=Path, default=ROOT / "data/sample/events_sample_100k.csv")
    parser.add_argument("--day", default="2019-11-01")
    parser.add_argument("--records", type=int, default=100000)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=900)
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/results")
    args = parser.parse_args()
    try:
        run(args)
    except (Exception, KeyboardInterrupt) as error:
        print(f"E2 failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
