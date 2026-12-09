"""Render the measured E4a ISR recovery series; accepts a committed result-summary.json."""
import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--e4-summary", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).parent / "figures")
    args = parser.parse_args()
    raw = args.e4_summary.read_bytes()
    result = json.loads(raw)
    if result["experiment"] != "E4a" or result["status"] != "passed":
        raise ValueError("Expected a verified E4a result")
    restart = next(event["at"] for event in result["fault_events"]
                   if event["event"] == "restart_requested")
    origin = datetime.fromisoformat(restart.replace("Z", "+00:00"))
    points = []
    for observation in result["isr_observations"]:
        moment = datetime.fromisoformat(observation["at"].replace("Z", "+00:00"))
        points.append({"at": observation["at"], "seconds_after_start_returned": (moment-origin).total_seconds(),
                       "minimum_isr": min(observation["isr_sizes"].values())})
    if not points:
        raise ValueError("No measured ISR observations")

    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    figure, axis = plt.subplots(figsize=(8, 4.5), layout="constrained")
    axis.plot([point["seconds_after_start_returned"] for point in points],
              [point["minimum_isr"] for point in points], color="#326ca8", marker="o",
              label="Observed minimum across 6 partitions")
    axis.axhline(2, color="#cc7a27", linestyle="--", linewidth=1, label="Configured minimum ISR = 2")
    axis.set_xlabel("Seconds after Docker start returned")
    axis.set_ylabel("In-sync replicas")
    axis.set_yticks([2, 3])
    axis.set_ylim(1.8, 3.2)
    axis.set_title("E4a: measured ISR recovery after broker restart")
    axis.legend(loc="upper left")
    args.output_dir.mkdir(parents=True, exist_ok=True)
    for suffix in ("png", "svg"):
        target = args.output_dir / ("e4a-isr-recovery." + suffix)
        figure.savefig(target, dpi=180)
        if suffix == "svg":
            target.write_text("\n".join(line.rstrip() for line in target.read_text(encoding="utf-8").splitlines()) + "\n", encoding="utf-8")
    plt.close(figure)
    provenance = {"run_id": result["run_id"], "source_file": args.e4_summary.name,
                  "source_sha256": hashlib.sha256(raw).hexdigest(), "series": points,
                  "origin_semantics": "legacy restart_requested event is recorded after Docker start returns",
                  "measurement": "discrete metadata observations, approximately one-second polling"}
    (args.output_dir / "e4a-isr-recovery.source.json").write_text(
        json.dumps(provenance, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
