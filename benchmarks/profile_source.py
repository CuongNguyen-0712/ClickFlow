"""Rebuild the chapter 3 source profile with bounded memory and no Spark dependency."""
import json
from collections import Counter
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as csv

from src.common.config import ROOT


def profile(source):
    with source.open(encoding="utf-8") as handle:
        columns = handle.readline().strip().split(",")
    reader = csv.open_csv(
        source, read_options=csv.ReadOptions(block_size=16 * 1024 ** 2),
        convert_options=csv.ConvertOptions(column_types={key: pa.string() for key in columns},
                                           strings_can_be_null=True, null_values=[""]),
    )
    counts = {key: Counter() for key in ("day", "hour", "type", "nulls")}
    for batch in reader:
        for name in columns:
            counts["nulls"][name] += batch[name].null_count
        timestamps = batch["event_time"]
        groups = {"day": pc.utf8_slice_codeunits(timestamps, 0, 10),
                  "hour": pc.utf8_slice_codeunits(timestamps, 11, 13), "type": batch["event_type"]}
        for name, values in groups.items():
            for pair in pc.value_counts(values).to_pylist():
                counts[name][pair["values"] or "(missing)"] += pair["counts"]
    return dict(counts, rows=sum(counts["day"].values()), bytes=source.stat().st_size)


if __name__ == "__main__":
    result = profile(ROOT / "data/raw/2019-Nov.csv")
    target = ROOT / "benchmarks/results/eda-2019-Nov.json"
    target.write_text(json.dumps(result, indent=2, sort_keys=True), encoding="utf-8")
    print(target, result["rows"])
