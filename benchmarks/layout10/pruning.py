"""Attribute delays in a completed live maintenance replay without opening its store.

The maintenance runner issues one write at a time. Admission uses a request
sequence, publication uses an epoch, and more than one receipt may publish
together. Attribute shared stages to each affected request for latency only.
Use native timestamps to separate waiting behind a cycle from moving the
retention point. Explicit calls may overlap independent background work.
"""

import argparse
from bisect import bisect_right
from collections import defaultdict
import json
from pathlib import Path
from statistics import fmean

from evidence import distribution
from inputs import require
from profile_ingest import timings
from progress import trace
from wal import checkpoint_windows


def exposure(rows, budget, spans):
    """Report deadlines inside a span separately from any temporal overlap.

    Each set must be internally disjoint. Longer writes have more opportunity
    to touch a span. Also test a fixed interval of one paired idle median
    after each deadline, regardless of the actual commit time. Ignore
    coalesced notifications that cannot resolve a positive duration.
    """
    spans = sorted((a, b) for a, b in spans if b > a)
    ends = [b for _, b in spans]
    require(all(end <= following[0] for end, following in zip(ends, spans[1:])),
            "overlapping intervals within one maintenance stage")
    median_ns = round(budget / 2 * 1_000_000)
    inside = missed = touched = late = fixed = fixed_late = 0
    for due, commit, row in rows:
        idx = bisect_right(ends, due)
        if idx == len(spans):
            continue
        over = row["latency"] > budget
        if spans[idx][0] < due + median_ns:
            fixed += 1
            fixed_late += over
        if spans[idx][0] < commit:
            touched += 1
            late += over
        if spans[idx][0] <= due:
            inside += 1
            missed += over
    return dict(inside=inside, misses_inside=missed, fixed=fixed, misses_fixed=fixed_late,
                overlapping=touched, misses_overlapping=late)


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
    by_sequence = ("append", "log_commit", "accepted")
    by_epoch = ("commit", "pending", "apply", "publish_setup", "check",
                "driver_turn_wait", "publish_owner_wait")
    for event in events:
        kind = event["event"]
        if kind == "profile":
            for stage, key, first, last in event["samples"]:
                if stage.startswith("prune_") or stage in ("reclaim", "settlement",
                                                          "derived_publish", "derived_commit"):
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
            if stage in ("driver_turn_wait", "publish_owner_wait", "accepted") and stage not in stages:
                continue  # Trace predates the optional lock timers.
            index = sequence[key] if stage in by_sequence else epoch[key]
            require(index in stages[stage], f"missing {stage} for {key}")
            first, last = stages[stage][index]
            row[stage] = (last - first) / 1e6
        # One receipt may join a driver turn already under way. Limit
        # this charge to the wait actually between its visibility and
        # pending read. Keep signed gaps for shared publication epochs.
        logged = stages["log_commit"][sequence[key]][1]
        pending = stages["pending"][epoch[key]][0]
        row["log_to_pending"] = (pending - logged) / 1e6
        if "accepted" in stages:
            require(epoch[key] in stages["driver_turn_wait"], "missing driver turn for admission")
            visible = stages["accepted"][sequence[key]][1]
            row["visible_to_pending"] = (pending - visible) / 1e6
            first, last = stages["driver_turn_wait"][epoch[key]]
            row["turn_after_visible"] = max(0, min(pending, last) - max(visible, first)) / 1e6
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
    checkpoints, unmatched = checkpoint_windows(events)
    exposures = {name: samples[name] for name in ("settlement", "derived_publish", "derived_commit")
                 if name in samples}
    if "settlement" in samples:
        # A background step can run while a caller waits in the queue.
        # Only label those known to be outside *every* manual interval.
        calls = [(e["start_ns"], e["end_ns"]) for e in events
                 if e["event"] in ("pruned", "flush", "flush_partial")]
        exposures["settlement_outside_calls"] = [
            (a, b) for a, b in samples["settlement"]
            if not any(x < b and a < y for x, y in calls)]
    if checkpoints:
        exposures["wal"] = checkpoints
    phases = {}
    for name, rows in groups.items():
        phase = longest["phase"] if name in ("during", "outside") else window_phases.get(name, name)
        idle = "idle-" + phase.split("-")[-1]
        require(idle in summary["phases"], "missing paired control")
        budget = 2 * summary["phases"][idle]["commit_ms"]["p50"]
        phases[name] = summarize_rows([row for _, _, row in rows], budget)
        if exposures:
            phases[name]["exposure"] = {label: exposure(rows, budget, spans)
                                        for label, spans in exposures.items()}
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
            "wal": {"pairs": len(checkpoints), "unmatched": unmatched,
                    "coalesced": sum(a == b for a, b in checkpoints)},
            "maintenance_ms": {name: summary["stages_ms"][name] for name in samples}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--turns", type=int, nargs=3, metavar=("SEALED", "NATIVE", "NAMES"),
                        help="independent inventory for one retirement wave")
    args = parser.parse_args()
    print(json.dumps(diagnose(trace(args.events), args.turns), indent=2))
