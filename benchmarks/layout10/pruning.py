"""Attribute delays in a completed live maintenance replay without opening its store.

The maintenance runner issues one write at a time. Admission uses a request
sequence, publication uses an epoch, and more than one receipt may publish
together. Attribute shared stages to each affected request for latency only.
Use native timestamps to separate waiting behind a cycle from moving the
retention point. Explicit calls may overlap independent background work.
"""

import argparse
from collections import defaultdict
import json
from pathlib import Path
from statistics import fmean

from evidence import distribution
from inputs import require
from profile_ingest import timings
from progress import trace


def summarize_rows(rows, budget):
    """Compare stage costs on all requests and those beyond the paired budget."""
    late = [row for row in rows if row["latency"] > budget]
    result = {"latency_ms": distribution(row["latency"] for row in rows),
              "budget_ms": budget, "misses": len(late)}
    for name, group in (("mean_ms", rows), ("miss_mean_ms", late)):
        if group:
            result[name] = {stage: fmean(row[stage] for row in group) for stage in group[0]}
    return result


def reclaim_windows(steps, counts):
    """Split a single retirement wave using independently counted work.

    This is valid only with a fixed set of expired streams, one affected
    group or native batch per step, and no retries or additional plan edits.
    Gaps between steps within a group are included in its wall time.
    """
    require(len(counts) == 3 and min(counts) >= 0 and sum(counts) == len(steps),
            "retirement inventory disagrees with successful reclaim steps")
    windows = {}
    index = 0
    for name, count in zip(("sealed", "native", "names"), counts):
        if count:
            group = steps[index:index + count]
            windows[name] = dict(start_ns=group[0][0], end_ns=group[-1][1], steps=count,
                                 active_ms=sum(b - a for a, b in group) / 1e6)
            index += count
    return windows


def diagnose(events, counts=None):
    """Validate the trace, then separate arrivals inside the longest prune call.

    Use scheduled deadlines to select arrivals. Selecting requests by whether
    they intersected a call would overrepresent slow writes. A call's wait,
    preparation and state-lock intervals are disjoint. The SQL transaction
    is nested under the state lock. Reclamation can run on another thread.
    """
    events = list(events)
    summary = timings(events)
    offset = next(e["offset_ns"] for e in events if e["event"] == "profile_clock")
    prunes = [e for e in events if e["event"] == "pruned"]
    require(prunes, "missing prune calls")
    longest = max(prunes, key=lambda e: e["end_ns"] - e["start_ns"])
    start, end = longest["start_ns"], longest["end_ns"]
    samples = defaultdict(list)
    due, sequence, epoch = {}, {}, {}
    stages = defaultdict(dict)
    by_sequence = ("append", "log_commit")
    by_epoch = ("commit", "pending", "apply", "publish_setup", "check",
                "driver_turn_wait", "publish_owner_wait")
    for event in events:
        kind = event["event"]
        if kind == "profile":
            for stage, key, first, last in event["samples"]:
                if stage.startswith("prune_") or stage == "reclaim":
                    samples[stage].append((first + offset, last + offset))
                if stage in by_sequence + by_epoch:
                    require(key not in stages[stage], f"duplicated {stage} timing")
                    stages[stage][key] = first + offset, last + offset
        elif kind in ("offered", "admitted", "observed"):
            key = event["phase"], event["request"]
            if kind == "offered":
                due[key] = event["due_ns"]
            elif kind == "admitted":
                require(key not in sequence, "duplicate admission")
                sequence[key] = event["sequence"]
            elif "source_ms" in event:
                epoch[key] = event["epoch"]
    require(due.keys() == sequence.keys() == epoch.keys(), "incomplete receipt mapping")
    windows = reclaim_windows(samples.get("reclaim", []), counts) if counts else {}
    # Once the worker yields, a later short prune can be the longest
    # synchronous call. Attribute each step by its own native timestamps.
    window_phases = {}
    groups = defaultdict(list)
    for key, deadline in due.items():
        phase = key[0]
        row = {}
        for stage in by_sequence + by_epoch:
            if stage in ("driver_turn_wait", "publish_owner_wait") and stage not in stages:
                continue  # Trace predates the optional lock timers.
            index = sequence[key] if stage in by_sequence else epoch[key]
            require(index in stages[stage], f"missing {stage} for {key}")
            first, last = stages[stage][index]
            row[stage] = (last - first) / 1e6
        committed = stages["commit"][epoch[key]][1]
        row["latency"] = (committed - deadline) / 1e6
        groups[phase].append((deadline, committed, row))
        if phase == longest["phase"]:
            groups["during" if start <= deadline < end else "outside"].append(groups[phase][-1])
        for label, window in windows.items():
            if window["start_ns"] <= deadline < window["end_ns"]:
                require(window_phases.setdefault(label, phase) == phase,
                        "reclamation group crosses trial conditions")
                groups[label].append(groups[phase][-1])
    phases = {}
    for name, rows in groups.items():
        phase = longest["phase"] if name in ("during", "outside") else window_phases.get(name, name)
        idle = "idle-" + phase.split("-")[-1]
        require(idle in summary["phases"], "missing paired control")
        budget = 2 * summary["phases"][idle]["commit_ms"]["p50"]
        phases[name] = summarize_rows([row for _, _, row in rows], budget)
        if phase.startswith("prune-"):
            # An intersection rules out neither common causes nor deferred costs.
            # Include no-op calls since they can also take locks.
            intervals = {"call": [(p["start_ns"], p["end_ns"]) for p in prunes if p["phase"] == phase]}
            if "prune_state" in samples:
                intervals["state_lock"] = samples["prune_state"]
            for label, spans in intervals.items():
                phases[name]["misses_overlapping_" + label] = sum(
                    row["latency"] > budget and any(a < y and b > x for x, y in spans)
                    for a, b, row in rows)
    window = {"phase": longest["phase"], "duration_ms": (end - start) / 1e6,
              "previous": longest["previous"], "actual": longest["actual"]}
    for stage, spans in samples.items():
        # A worker can be partway through a file when the call begins.
        overlap = [(min(b, end) - max(a, start)) / 1e6 for a, b in spans if a < end and b > start]
        window[stage] = {"count": len(overlap), "overlap_ms": sum(overlap)}
    return {"longest_call": window, "phases": phases, "reclaim_windows": windows,
            "maintenance_ms": {name: summary["stages_ms"][name] for name in samples}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--turns", type=int, nargs=3, metavar=("SEALED", "NATIVE", "NAMES"),
                        help="independent inventory for one retirement wave")
    args = parser.parse_args()
    print(json.dumps(diagnose(trace(args.events), args.turns), indent=2))
