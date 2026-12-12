"""Audit manifest for reconcile.py from the Kafka->Delta driver logs of a Demo load (one or more driver runs).

    python -m benchmarks.demo_audit --days 2019-11-01..2019-11-07 --sent 11570698 \
        --log <driver-1.log> --log <driver-2.log> --out data/raw/demo-week/audit-manifest.json

Sums every `stream_batch_committed` (bronze/quarantine inserts, durable duplicates ignored, conflicts) and
`dedup_progress` (stateful duplicate and watermark drops) line over all driver logs, because Prometheus counters
reset when a driver restarts. A batch logged twice (re-run after a crash before the checkpoint commit) is counted
by (run_id/log, batch_id) once per log; MERGE makes the second write a durable duplicate, which is reported.

The drop counters are global, not per event_date. The per-day manifest therefore claims 0 for every day only when
the totals over the whole load are 0; any non-zero drop cannot be attributed to a day and the script fails instead
of guessing. It also requires bronze + quarantine + drops == messages sent (the simulator's delivered count).
"""
import argparse
import json
import sys
from pathlib import Path

from src.common.config import load
from src.sources.simulator import parse_days

KEYS = ("bronze_inserted", "quarantine_inserted", "duplicates_ignored", "conflicting_event_ids")


def scan(path):
    """Totals of one driver log."""
    totals = dict.fromkeys(KEYS + ("duplicates_dropped", "late_records_dropped", "batches"), 0)
    seen_commit, seen_dedup = set(), set()
    for line in Path(path).read_text(encoding="utf-8", errors="replace").splitlines():
        start = line.find('{"event": ')
        if start < 0:
            continue
        try:
            doc = json.loads(line[start:])
        except json.JSONDecodeError:
            continue
        if doc.get("event") == "stream_batch_committed" and doc["batch_id"] not in seen_commit:
            seen_commit.add(doc["batch_id"])
            totals["batches"] += 1
            for key in KEYS:
                totals[key] += doc.get(key) or 0
        elif doc.get("event") == "dedup_progress" and (doc.get("run_id"), doc.get("batch_id")) not in seen_dedup:
            seen_dedup.add((doc.get("run_id"), doc.get("batch_id")))
            totals["duplicates_dropped"] += doc.get("duplicates_dropped") or 0
            totals["late_records_dropped"] += doc.get("late_records_dropped") or 0
    return totals


def build(days, sent, logs):
    per_log = {str(p): scan(p) for p in logs}
    total = {k: sum(t[k] for t in per_log.values()) for k in next(iter(per_log.values()))}
    accounted = (total["bronze_inserted"] + total["quarantine_inserted"] + total["duplicates_dropped"]
                 + total["late_records_dropped"])
    problems = []
    if accounted != sent:
        problems.append(f"bronze+quarantine+drops={accounted} != sent={sent}")
    nonzero = {k: total[k] for k in ("duplicates_dropped", "late_records_dropped", "duplicates_ignored",
                                     "conflicting_event_ids", "quarantine_inserted") if total[k]}
    if nonzero:
        problems.append(f"non-zero drops/ignores/quarantine cannot be attributed per day: {nonzero}")
    lake = load()["lake"]
    sim_file = load()["simulator"]["files"][0]
    manifest = {
        "source_path": lake["raw_csv"].rstrip("/") + "/" + sim_file,
        "bronze_path": lake["bronze"].rstrip("/"),
        "quarantine_path": lake["quarantine"].rstrip("/"),
        "days": [{"event_date": d.isoformat(), "duplicates_dropped": 0, "late_records_dropped": 0,
                  "durable_duplicates_ignored": 0} for d in days],
        "quarantine_dates": [],
        "evidence": {"scope": "Demo load, clean replay (no fault injection), days replayed sequentially in "
                              "event_time order", "messages_sent": sent, "totals": total, "per_driver_log": per_log,
                     "attribution": "all drop/ignore counters are 0 over the whole load, so 0 per day"},
    }
    return manifest, problems


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--days", required=True, help='"a..b" or "a,b"')
    ap.add_argument("--sent", type=int, required=True, help="messages delivered by the simulator")
    ap.add_argument("--log", action="append", required=True, help="driver log; repeat for each driver run")
    ap.add_argument("--out", type=Path, required=True)
    args = ap.parse_args(argv)
    manifest, problems = build(parse_days(args.days), args.sent, args.log)
    print(json.dumps(manifest["evidence"]["totals"]))
    if problems:
        print("\n".join(problems), file=sys.stderr)
        return 1
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(manifest, indent=1), encoding="utf-8")
    print(f"manifest: {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
