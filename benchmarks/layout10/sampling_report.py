"""Export sampling summaries, maintenance phases and queue age plots."""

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


def phases(file):
    """Summarize aligned frame trials by scheduled time, even if commits slip.

    The 1 kHz sensors all share a receipt at each tick. Keeping one copy
    per tick gives each stream the same weight without expanding 60M rows.
    """
    data = json.loads(file.read_text())
    seconds = data["seconds"]
    if not (data["frames"] and data["ms"] == 100 and data["hz"] == 1000
            and seconds % 4 == 0 and data.get("reopened")):
        raise ValueError("expected a completed four-phase frame trial")
    records = [json.loads(line) for line in file.with_suffix(".jsonl").read_text().splitlines()]
    events = [json.loads(line) for line in file.with_suffix(".upkeep.jsonl").read_text().splitlines()]
    if (len(records) != seconds * 10 or any(r["rows"] != data["streams"] * 100 for r in records)
            or any(b["sequence"] != a["sequence"] + 1 for a, b in zip(records, records[1:]))):
        raise ValueError("expected consecutive, complete 100 ms requests")
    samples = [e["status"] for e in events if e["event"] == "sample"]
    if [e["tick"] for e in events if e["event"] == "sample"] != list(range(seconds)):
        raise ValueError("missing maintenance samples")
    prunes = [e for e in events if e["event"] == "prune"]
    if not any(e["actual"] >= 2 and e["at_s"] < seconds for e in prunes):
        raise ValueError("retirement was never eligible during the load")
    origin = records[0]["origin"]
    for i, name in enumerate(("initial", "settlement", "pruning", "recovery")):
        start, end = i * seconds // 4, (i + 1) * seconds // 4
        chunk = records[start * 10:end * 10]
        deadline = np.arange(start * 10 + 1, end * 10 + 1) * 100
        row = dict(run=file.stem, phase=name, requests=len(chunk),
                   epochs=len({r["epoch"] for r in chunk}),
                   pending_peak=max(s["pending"] for s in samples[start:end]),
                   log_peak=max(s["change_log"] for s in samples[start:end]))
        for stage in ("admitted", "source", "derived"):
            delay = (np.array([r[stage] for r in chunk]) - origin) / 1e6 - deadline
            # Each 100 ms frame covers a complete set of mean buckets.
            latency = delay[:, None] + np.arange(1, 101)
            for key, values in (("deadline", delay), ("sample", latency)):
                quantiles = np.percentile(values, [50, 90, 99, 100])
                for q, value in zip(("p50", "p90", "p99", "max"), quantiles):
                    row[f"{stage}_{key}_{q}_ms"] = round(float(value), 3)
            row[stage + "_over_500ms_pct"] = round(float((latency > 500).mean() * 100), 3)
            row[stage + "_oldest_peak_ms"] = max(data[stage]["oldest_ms"][start:end])
        yield row


def plot_backlog(files, destination):
    """Show sampled queue ages on a common scale across both offered rates."""
    import matplotlib.pyplot as plt

    fig, axes = plt.subplots(len(files), 1, squeeze=False, sharex=True, sharey=True,
                             figsize=(11, 2.35 * len(files) + 1.25))
    peak = 0
    for index, file in enumerate(files):
        data = json.loads(Path(file).read_text())
        ax = axes[index, 0]
        seconds = data["seconds"]
        x = np.arange(1, seconds + 1)
        for i, phase in enumerate(("Normal upkeep", "Explicit settlement", "Pruning", "Normal upkeep")):
            if i in (1, 2):
                ax.axvspan(i * seconds / 4, (i + 1) * seconds / 4,
                           color=("#eaf3f3" if i == 1 else "#fbf1e2"), lw=0)
            if not index:
                ax.text((i + 0.5) / 4, 1.07, phase, transform=ax.transAxes, ha="center", fontsize=10)
        for stage, label, color in (("derived", "Awaiting evaluation", "#884b99"),
                                    ("source", "Awaiting source publication", "#087b82")):
            peak = max(peak, max(data[stage]["oldest_ms"]))
            ax.step(x, data[stage]["oldest_ms"], where="pre", label=label, lw=1.2, color=color)
        ax.set_xlim(0, seconds)
        ax.set_ylabel(f'{data["rows"] // seconds:,} / s\nAge (ms)')
        ax.grid(axis="y", color="#cdd5df", lw=0.5)
        ax.spines[["top", "right", "left"]].set_visible(False)
        ax.set_xticks(np.linspace(0, seconds, 9))
    axes[0, 0].set_ylim(0, 1.06 * peak)
    axes[-1, 0].set_xlabel("Elapsed time (seconds)")
    fig.suptitle("Age of the oldest outstanding sample, measured once per second", fontsize=15, y=0.98)
    fig.legend(*axes[0, 0].get_legend_handles_labels(), ncol=2, loc="upper center",
               bbox_to_anchor=(0.5, 0.925), frameon=False)
    fig.subplots_adjust(left=0.11, right=0.976, bottom=0.12, top=0.77, hspace=0.15)
    fig.savefig(destination, dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--backlog"]:
        plot_backlog(sys.argv[3:], sys.argv[2])
        sys.exit(0)
    if sys.argv[1:2] == ["--phases"]:
        rows = [row for file in sys.argv[2:] for row in phases(Path(file))]
    else:
        rows = [metrics(Path(file)) for file in sys.argv[1:]]
    fields = list(dict.fromkeys(k for row in rows for k in row))
    writer = csv.DictWriter(sys.stdout, fieldnames=fields, lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
