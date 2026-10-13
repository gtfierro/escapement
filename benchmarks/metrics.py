"""Transparent timing summaries; all percentiles are over individual requests."""
from bisect import bisect_left
import csv
import json
import math
from pathlib import Path


def distribution(values):
    values = sorted(values)
    if not values:
        return {"count": 0, "p50": None, "p95": None, "p99": None, "max": None}

    def percentile(fraction):
        position = (len(values) - 1) * fraction
        lower = math.floor(position)
        upper = math.ceil(position)
        return values[lower] + (values[upper] - values[lower]) * (position - lower)

    return {"count": len(values), "p50": percentile(.5), "p95": percentile(.95),
            "p99": percentile(.99), "max": values[-1]}


def correlate(requests, reports, *, reports_dropped):
    # Reports may be collected before ingest() returns; correlate after the run.
    # Frontier completion covers all admitted requests through that sequence.
    frontiers = [item["report"]["applied"] for item in reports]
    for request in requests:
        request["completed_ns"] = None
        if request["sequence"] is None or reports_dropped:
            continue
        index = bisect_left(frontiers, request["sequence"])
        if index < len(reports):
            request["completed_ns"] = reports[index]["completed_ns"]


def write_csv(path: Path, rows, fields):
    with path.open("w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")
