"""Summarize a live or completed replay using only its append-only trace.

Never open the store or infer publication from admission. A source observation
is an upper bound on publication latency. Only the later digest checks can
establish that the migrated source values survived settlement and reopen.
"""

import argparse
import json
from collections import defaultdict
from itertools import takewhile
from pathlib import Path

from evidence import distribution
from inputs import BATCH, require


def trace(path):
    """Read complete records only. The writer may still be appending the last line."""
    with path.open("rb") as events:
        for line in events:
            if line.endswith(b"\n"):
                yield json.loads(line)


def trend(samples):
    """Compare the first and last quarters by scheduled arrival, even if replies reorder."""
    ordered = sorted(samples, key=lambda r: r["due_ns"])
    width = len(ordered) // 4
    if not width:
        return {}
    return {name: distribution(r["source_ms"] for r in group if "source_ms" in r)
            for name, group in (("first", ordered[:width]), ("last", ordered[-width:]))}


def report(events):
    """Join receipts by phase and key. Keep failed and outstanding offers in the totals."""
    offers = defaultdict(dict)
    errors = []
    faults = {}
    drain = {}
    backlog = []
    peaks = defaultdict(int)
    rows_read = 0
    prunes = defaultdict(list)
    flushes = defaultdict(lambda: {"complete": 0, "partial": 0})
    source_shards = 0
    last_sample = None
    end = 0
    state = "incomplete"
    for event in events:
        kind = event["event"]
        end = event["t_ns"]
        if kind == "sample":
            status = event["status"]
            last_sample = status
            for field in ("fault", "evaluator_fault", "upkeep_fault", "prune_fault"):
                if status.get(field) is not None:
                    faults.setdefault(field, {"t_ns": end, "error": status[field]})
            backlog.append((end, status["change_log"]))
            for key in ("disk_bytes", "spill_bytes", "parquet_bytes", "rss_bytes"):
                peaks[key] = max(peaks[key], event[key])
            for key in ("change_log", "pending", "retired_files", "sealed_files"):
                peaks[key] = max(peaks[key], status[key])
        elif kind == "drain":
            drain[event["phase"]] = event["catch_up_ms"]
        elif kind == "read" and event["name"] == "source-shard":
            # A read event precedes its comparison, so count reads separately
            # from successful completion of the whole verification pass.
            rows_read += event["rows"]
        elif kind == "expected" and event["kind"] == "source":
            source_shards += 1
        elif kind == "pruned":
            prunes[event["phase"]].append(event["actual"])
        elif kind in ("flush", "flush_partial"):
            flushes[event["phase"]]["partial" if kind == "flush_partial" else "complete"] += 1
        elif kind in ("failure", "aborted", "open"):
            errors.append(event)
        elif kind in ("offered", "admitted", "observed"):
            phase = offers[event["phase"]]
            key = event["request"]
            if kind == "offered":
                require(key not in phase, "repeated offer")
                phase[key] = {"due_ns": event["due_ns"], "rows": event["rows"]}
            else:
                for name, value in event.items():
                    if name.endswith("_ms"):
                        require(name not in phase[key], f"duplicate {name} for {key}")
                        phase[key][name] = value
        if kind in ("aborted", "reopened"):
            state = kind

    phases = {}
    for phase, by_id in offers.items():
        rows = list(by_id.values())
        metrics = {name: distribution(r[name] for r in rows if name in r)
                   for name in ("admit_ms", "source_ms", "confirmed_ms", "cursor_ms", "built_ms")}
        published = [r for r in rows if "source_ms" in r]
        phases[phase] = {
            "offered": len(rows), "admitted_rows": sum(r["rows"] for r in rows if "admit_ms" in r),
            "source_observed_rows": sum(r["rows"] for r in published),
            "missing_source": len(rows) - len(published),
            "missing_cursor": len(rows) - metrics["cursor_ms"]["n"],
            "metrics": metrics, "source_ms_by_quarter": trend(rows),
            "catch_up_ms": drain.get(phase),
        }
        if phase in drain:
            # Only scheduled writes request built observation and readback for
            # every receipt. Activation and bulk have different contracts.
            for name in ("confirmed", "built"):
                phases[phase]["missing_" + name] = len(rows) - metrics[name + "_ms"]["n"]
        if phase == "bulk":
            phases[phase]["full_batch_rows_observed"] = sum(
                r["rows"] for r in published if r["rows"] == BATCH
            )

    return {"state": state, "elapsed_s": end / 1e9, "last_sample": last_sample,
            "sampled_peaks": dict(peaks), "phases": phases, "issues": errors,
            "first_sampled_faults": faults,
            "flush_results": dict(flushes),
            "source_shards_exported": source_shards, "source_rows_read_including_reopen": rows_read,
            "prune_results": {phase: {"attempts": len(points), "first_floor": points[0],
                                      "last_floor": points[-1]} for phase, points in prunes.items()},
            "backlog": backlog}


def main():
    """Print JSON and optionally export a time series for plotting the sampled backlog."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--through-seconds", type=int, help="stop at a reproducible trace cutoff")
    parser.add_argument("--backlog", type=Path, help="new CSV of elapsed seconds and unsettled rows")
    args = parser.parse_args()
    events = trace(args.directory / "events.jsonl")
    if args.through_seconds is not None:
        require(args.through_seconds > 0, "cutoff must be positive")
        cutoff = args.through_seconds * 1_000_000_000
        events = takewhile(lambda event: event["t_ns"] <= cutoff, events)
    result = report(events)
    samples = result.pop("backlog")
    if args.backlog:
        with args.backlog.open("x") as output:
            print("seconds,change_log", file=output)
            for when, count in samples:
                print(f"{when / 1e9:.6f},{count}", file=output)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
