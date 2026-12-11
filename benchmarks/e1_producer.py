"""E1: finite C3 producer comparison; acks=1 explicitly disables idempotence."""
import argparse
import csv
import json
import sys
import uuid
from pathlib import Path

from benchmarks.ingestion_common import (consume_snapshot, create_topic, isolated_topic,
    load_sample, finite_timeout, producer_config, publish, publish_application, utc_now, write_json)
from benchmarks.ingestion_runs import record_run
from src.common.config import ROOT, load


def run(args):
    pipeline = load()
    if args.bootstrap_servers:
        pipeline = {**pipeline, "kafka": {**pipeline["kafka"],
                                       "bootstrap_servers": args.bootstrap_servers}}
    events, source = load_sample(args.sample, args.day, args.records)
    run_id = uuid.uuid4().hex
    output = Path(args.output) / f"e1-{run_id}"
    output.mkdir(parents=True)
    summary = []
    for compression in ("none", "lz4", "zstd"):
        for acks in ("1", "all"):
            label = f"{compression}-acks{acks}"
            topic = isolated_topic("e1", run_id + "-" + label, 6, 1)
            config = producer_config(pipeline, compression, acks)
            result = {"experiment": "E1", "run_id": run_id, "case": label,
                      "recorded_at": utc_now(), "source": source, "topic": topic,
                      "config": config, "status": "failed"}
            try:
                create_topic(config["bootstrap.servers"], topic, 6)
                engine = publish_application if args.engine == "application" else publish
                measured = engine(events, topic, config, timeout=args.timeout)
                ids = measured.pop("acknowledged_ids")
                result["producer"] = measured
                result["reconciliation"] = consume_snapshot(
                    config["bootstrap.servers"], topic, 6, ids, timeout=args.timeout)
                if not result["reconciliation"]["matched"]:
                    raise RuntimeError("Kafka event-ID reconciliation failed")
                result["status"] = "passed"
            except Exception as error:
                result["error"] = f"{type(error).__name__}: {error}"
                write_json(output / f"{label}.json", result)
                raise
            write_json(output / f"{label}.json", result)
            summary.append({"case": label, "compression": compression, "acks": acks,
                "idempotent": config["enable.idempotence"], **measured})
            print(json.dumps({"case": label, "status": "passed", **measured}), flush=True)
            artifact = (output / f"{label}.json").resolve()
            if artifact.is_relative_to(ROOT.resolve()):
                artifact = artifact.relative_to(ROOT.resolve()).as_posix()  # repo-relative for the shared CSV
            record_run("E1", {"compression": compression, "acks": acks}, events=measured["delivered"],
                       throughput_eps=measured["records_per_second"],
                       latency_p95_ms=measured.get("latency_p95_ms"), run_id=run_id,
                       artifact=artifact, path=Path(args.output) / "ingestion_runs.csv")
    with (output / "summary.csv").open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=list(summary[0]))
        writer.writeheader()
        writer.writerows(summary)
    durable = [row for row in summary if row["idempotent"]]
    choice = max(durable, key=lambda row: row["records_per_second"])
    write_json(output / "summary.json", {"experiment": "E1", "run_id": run_id, "source": source,
        "status": "passed", "cases": summary,
        "recommended_durable_compression": choice["compression"],
        "recommendation_scope": "This finite sample and host; production acks=all remains required."})
    print(f"Evidence: {output}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", type=Path, default=ROOT / "data/sample/events_sample_100k.csv")
    parser.add_argument("--day", default="2019-11-01")
    parser.add_argument("--records", type=int, default=100000)
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--engine", choices=["client", "application"], default="client")
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--output", type=Path, default=ROOT / "benchmarks/results")
    args = parser.parse_args()
    try:
        finite_timeout(args.timeout)
    except ValueError as error:
        parser.error(str(error))
    try:
        run(args)
    except (Exception, KeyboardInterrupt) as error:
        print(f"E1 failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
