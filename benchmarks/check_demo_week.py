"""Check the archived seven-day run offline, without reading live Kafka or Delta."""
import csv
import json
from pathlib import Path

from benchmarks.demo_audit import scan


def check(results):
    root = results / "demo-week-20261211"
    days = [f"2019-11-{day:02}" for day in range(1, 8)]
    source = json.loads((results / "eda-2019-Nov.json").read_bytes())["day"]
    sent = json.loads((root / "simulator.log").read_text(encoding="utf8").splitlines()[-1])
    evidence = json.loads((root / "audit-manifest.json").read_bytes())["evidence"]
    with (root / "reconcile.csv").open(encoding="utf8", newline="") as stream:
        rows = list(csv.DictReader(stream))
    if [row["event_date"] for row in rows] != days or sorted(sent["per_day"]) != days:
        raise ValueError("Unexpected demo dates")
    for row in rows:
        day = row["event_date"]
        report = json.loads((root / f"verify-{day}.json").read_bytes())
        result, = report["results"]["reconciliation"]
        diagnostics, = report["results"]["accounting_diagnostics"]
        if (report["sample"] or report["parameters"]["day"] != day
                or result["match"] is not True or not diagnostics["evidence_complete"]
                or any(diagnostics[key] != 0 for key in ("late_records_dropped", "duplicates_dropped",
                       "durable_duplicates_ignored", "rows_source_unassigned", "rows_quarantine_unassigned"))
                or not source[day] == sent["per_day"][day]["sent"] == result["rows_source"] == result["rows_bronze"]
                or result["rows_quarantine"] or result["duplicates_dropped"]
                or {key: str(value).lower() for key, value in result.items()} != row):
            raise ValueError(f"Inconsistent evidence for {day}")
    logs = [scan(root / name) for name in ("stream-driver.log", "stream-driver-2-drain.log")]
    totals = {key: sum(log[key] for log in logs) for key in logs[0]}
    count = sum(source[day] for day in days)
    if (totals != evidence["totals"] or sent["failed"] or sent["ok"] != len(days)
            or not count == sent["delivered"] == sent["sent"] == evidence["messages_sent"] == totals["bronze_inserted"]
            or any(n for key, n in totals.items() if key not in ("batches", "bronze_inserted"))):
        raise ValueError("Inconsistent delivery or driver totals")
    return count


if __name__ == "__main__":
    print("7/7 days matched, events:", check(Path(__file__).parent / "results"))
