"""Consolidate completed experiment artifacts without replaying the workloads."""
import csv
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory

from benchmarks.ingestion_runs import COLUMNS, RUNS_CSV, config_key


def read_json(path):
    return json.loads(path.read_text(encoding="utf-8"))


def trials(path):
    with path.open(encoding="utf-8", newline="") as source:
        yield from csv.DictReader(source)


def measurements(directory):
    """Yield comparable metrics only. A query duration is not an ingestion percentile."""
    experiment = directory.name.split("-")[0].upper()
    if experiment == "E1" and (directory / "runs.csv").exists():
        for row in trials(directory / "runs.csv"):
            if row["status"] == "passed":
                yield dict(config=config_key({"case": row["case"]}), events=row["records"],
                           throughput_eps=row["records_per_second"], latency_p95_ms=row["latency_p95_ms"],
                           run_id=row["topic"])
    elif experiment == "E2" and (directory / "summary.json").exists():
        count = read_json(directory / "summary.json")["source"]["rows"]
        for row in trials(directory / "trials.csv"):
            if row["status"] == "passed":
                yield dict(config=config_key({"partitions": row["partitions"], "workers": row["workers"]}),
                           run_id=row["case"], events=count, throughput_eps=row["bronze_records_per_second"])
    elif experiment == "E3" and (directory / "summary.csv").exists():
        for row in trials(directory / "trials.csv"):
            yield dict(config=config_key({"trigger": row["trigger_seconds"], "speed": row["speed"]}),
                       events=row["rows"], run_id=row["trial_id"], latency_p50_ms=row["p50_latency_ms"],
                       latency_p95_ms=row["p95_latency_ms"])
    elif experiment == "E4A" and (directory / "result-summary.json").exists():
        result = read_json(directory / "result-summary.json")
        if result["status"] == "passed":
            yield dict(config=config_key({"outage_s": result["outage_seconds"]}), events=result["source"]["rows"],
                       throughput_eps=result["bronze"]["bronze_records_per_second"], run_id=result["run_id"])
    elif experiment in {"E4B", "E5"} and (directory / "verification.json").exists():
        result = read_json(directory / "verification.json")
        if not result["passed"]:
            return
        if experiment == "E4B":
            yield dict(config="failure=driver", events=result["rows_source"], run_id=directory.name)
        else:
            for row in trials(directory / "query-trials.csv"):
                yield dict(config=config_key({"variant": row["variant_id"], "query": row["query"]}),
                           run_id=row["trial_number"], events=result["rows"], query_ms=row["elapsed_ms"])


def collect(root=RUNS_CSV.parent):
    # Keep live append-only runs separate from this reproducible view of archived results.
    target = root / "consolidated" / RUNS_CSV.name
    target.parent.mkdir(exist_ok=True)
    with TemporaryDirectory(dir=target.parent) as staging:
        snapshot = Path(staging) / target.name
        with snapshot.open("w", encoding="utf-8", newline="") as temp:
            writer = csv.DictWriter(temp, fieldnames=(*COLUMNS, "query_ms"))
            writer.writeheader()
            for directory in sorted(root.glob("e[1-5]*-*")):
                if not directory.is_dir() or any(tag in directory.name for tag in ("-aborted-", "-interrupted-")):
                    continue
                experiment = directory.name.split("-")[0].capitalize()
                for row in measurements(directory):
                    writer.writerow(dict(row, experiment=experiment, artifact=directory.name))
        os.replace(snapshot, target)
    return target


if __name__ == "__main__":
    print(collect())
