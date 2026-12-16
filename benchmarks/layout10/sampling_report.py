"""Combine sampling summaries and receipt traces into a CSV on stdout."""

from collections import Counter
import csv
import json
from pathlib import Path
import sys

import numpy as np


def warm_tail(data, records):
    """Drop the first two seconds of samples, retaining their later interference.

    Derive the final mean's publication from the receipt covering each
    stream's last input. A split can fall in the middle of a sampling tick.
    """
    streams, hz = data["streams"], data["hz"]
    samples = np.arange(data["rows"])
    due = samples // streams * (10**9 // hz)
    offsets = np.cumsum([r["rows"] for r in records])
    if offsets[-1] != data["rows"] or len(records) != data["requests"]:
        raise ValueError("incomplete receipt trace")
    result = {}
    for stage in ("source", "complete"):
        if stage == "complete" and "complete_ms" not in data:
            continue
        field = "derived" if stage == "complete" else "source"
        positions = samples
        if stage == "complete":
            width = streams * (hz // 10)
            positions = (samples // width + 1) * width - streams + samples % streams
        stamps = np.array([r[field] - r["origin"] for r in records])
        latency = (stamps[np.searchsorted(offsets, positions, side="right")] - due) / 1e6
        saved = data["complete_ms"] if stage == "complete" else data["source"]["ms"]
        if abs(np.percentile(latency, 99) - saved["p99"]) > 0.00051:
            raise ValueError("trace disagrees with reported freshness")
        warm = latency[due >= 2_000_000_000]
        if warm.size:
            result[stage + "_warm_p99_ms"] = round(float(np.percentile(warm, 99)), 3)
            result[stage + "_warm_over_500ms_pct"] = round(100 * float(np.mean(warm > 500)), 3)
    return result


def metrics(file):
    """Count a split flush once and its durable receipts individually."""
    data = json.loads(file.read_text())
    records = [json.loads(line) for line in file.with_suffix(".jsonl").read_text().splitlines()]
    sizes = Counter()
    for rec in records:
        sizes[rec["flush"]] += rec["rows"]
    if len(sizes) != data["flushes"]:
        raise ValueError("missing flush")
    row = dict(run=file.stem, frames=data.get("frames", False), with_mean="complete_ms" in data)
    for k in ("case", "driver", "seconds", "streams", "hz", "ms", "rows", "flushes", "requests",
              "transactions", "epochs", "cpu_cores", "peak_rss_mib", "writes_mib", "settled_rows"):
        row[k] = data[k]
    starts = np.array(list(sizes))
    ends = {r["flush"]: r["admitted"] for r in records}
    last = np.array(list(ends.values()))
    row["split_flushes"] = sum(n > 1 for n in Counter(r["flush"] for r in records).values())
    row["flush_work_ms_p50"] = round(float(np.median(last - starts)) / 1e6, 3)
    if len(starts) > 1:
        row["flush_gap_ms_p50"] = round(float(np.median(starts[1:] - last[:-1])) / 1e6, 3)
        row["flush_interval_ms_p50"] = round(float(np.median(np.diff(starts))) / 1e6, 3)
    row.update(flush_rows_mean=round(data["rows"] / len(sizes), 1), flush_rows_max=max(sizes.values()))
    for k in ("producer_late_ms", "batch_rows", "preparation_ms", "admission_ms", "complete_ms"):
        for q, value in data.get(k, {}).items():
            row[k + "_" + q] = value
    for stage in ("flush", "admitted", "source", "derived"):
        if stage == "derived" and not row["with_mean"]:
            continue
        s = data[stage]
        for q, value in s["ms"].items():
            row[stage + "_ms_" + q] = value
        for k in ("drain_ms", "rows_s"):
            row[stage + "_" + k] = s[k]
        for k in ("backlog", "oldest_ms"):
            row[stage + "_" + k + "_max"] = max(s[k])
            row[stage + "_" + k + "_end"] = s[k][-1]
    return row | warm_tail(data, records)


if __name__ == "__main__":
    rows = [metrics(Path(file)) for file in sys.argv[1:]]
    fields = list(dict.fromkeys(k for row in rows for k in row))
    writer = csv.DictWriter(sys.stdout, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
