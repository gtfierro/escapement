"""Combine individual runs into a flat CSV without external plotting packages."""
import argparse
import csv
import json
from pathlib import Path
import sys


def summarize(root, handle):
    fields = ["run", "status", "shape", "backend", "streams", "width", "depth", "workers",
              "rate_hz", "batch_size", "accepted_batches", "rejected_batches",
              "published_mutations_per_elapsed_s", "publication_p50_ms", "publication_p95_ms",
              "publication_p99_ms", "schedule_slip_p95_ms", "drain_s", "correctness_passed"]
    writer = csv.DictWriter(handle, fieldnames=fields)
    writer.writeheader()
    for path in sorted(root.rglob("summary.json")):
        result = json.loads(path.read_text())
        config = json.loads(path.with_name("config.json").read_text())
        row = {name: config[name] for name in fields if name in config}
        row.update({name: result[name] for name in fields if name in result})
        row["run"] = str(path.parent.relative_to(root))
        for quantile in ("p50", "p95", "p99"):
            row[f"publication_{quantile}_ms"] = result["publication_ms"][quantile]
        row["schedule_slip_p95_ms"] = result["schedule_slip_ms"]["p95"]
        writer.writerow(row)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.output:
        with args.output.open("w", newline="") as handle:
            summarize(args.root, handle)
    else:
        summarize(args.root, sys.stdout)


if __name__ == "__main__":
    main()
