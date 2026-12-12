"""Cross-check E6 using producer ACKs and committed batches, retaining Spark's raw counter."""
import csv
import json
from pathlib import Path

from src.monitoring.e6_quality import drain_counters


def reconcile_day(root, row):
    day = row["event_date"]
    logs = root / "logs"
    replay = (logs / f"replay-{day}.log").read_text(encoding="utf-8").splitlines()
    completed = [json.loads(line) for line in replay if '"msg": "done"' in line]
    if len(completed) != 1 or completed[0]["day"] != day:
        raise ValueError(f"{day}: expected one complete replay")
    producer = completed[0]
    drain = logs / f"drain-{day}.log"
    batches = {}
    for line in drain.read_text(encoding="utf-8").splitlines():
        start = line.find('{"event": "stream_batch_committed"')
        if start < 0:
            continue
        event = json.loads(line[start:])
        batch = event["batch_id"]
        if batches.setdefault(batch, event["input_rows"]) != event["input_rows"]:
            raise ValueError(f"{day}: conflicting input counts in batch {batch}")
    if not batches:
        raise ValueError(f"{day}: missing commit logs")
    measured, late = drain_counters(drain)
    after = sum(batches.values())
    removed = producer["delivered"] - after - late
    counts = {key: int(value) for key, value in row.items() if key not in {"event_date", "pass"}}
    matched = (
        producer["failed"] == producer["remaining"] == late == counts["late_records_dropped"] == 0
        and producer["sent"] == counts["rows_source"] == counts["rows_bronze"] == counts["bronze_unique_ids"]
        and after == counts["rows_bronze"] + counts["corrupt_in_quarantine"]
        and counts["corrupt_injected"] == counts["corrupt_in_quarantine"] == producer["faults"]["corrupt"]
        and counts["corrupt_wrong_reason"] == counts["quarantine_unexplained"] == 0
        and removed == counts["duplicates_injected"] == counts["duplicate_ids_once_in_bronze"]
        and removed == producer["faults"]["duplicate"]
        and measured == counts["duplicates_dropped_measured"]
    )
    return dict(day=day, delivered=producer["delivered"], after_dedup=after, inferred_removed=removed,
                spark_counter=measured, difference=measured - removed, data_match=matched,
                strict_match=row["pass"] == "True" and matched and measured == removed)


def audit(root):
    with (root / "e6.csv").open(encoding="utf-8", newline="") as source:
        rows = [reconcile_day(root, row) for row in csv.DictReader(source)]
    if not rows or len({row["day"] for row in rows}) != len(rows):
        raise ValueError("Expected one result per day")
    with (root / "accounting.csv").open("w", encoding="utf-8", newline="") as target:
        writer = csv.DictWriter(target, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return rows


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    results = audit(parser.parse_args().directory)
    print("Data checks:", sum(row["data_match"] for row in results), "/", len(results))
    print("Strict checks:", sum(row["strict_match"] for row in results), "/", len(results))
    if not all(row["data_match"] for row in results):
        raise SystemExit(2)
