"""Attribute a single reader replay to DuckDB statements and queued work.

Use Rust's own clock to intersect the driver's wait with the evaluator's
publication. The absolute phase bounds are only for external perf samples.
Means are per scheduled request. A shared publication contributes to the
latency of each receipt and cannot be summed to measure total CPU time.
"""

from argparse import ArgumentParser
from bisect import bisect_right
from collections import defaultdict
import json
from pathlib import Path
from statistics import fmean

from inputs import require
from profile_ingest import timings
from progress import trace


APPEND = ("append_begin", "append_read_state", "append_ids", "append_insert",
          "append_delete", "append_update_state")
PUBLISH = ("publish_owner_wait", "publish_snapshot", "publish_read_state",
           "publish_update_state", "publish_clear_log", "publish_epoch", "publish_metadata")
STATE = ("publish_read_state", "publish_update_state")


def overlaps(intervals):
    """Index disjoint evaluator intervals for clipping to a driver's visible wait."""
    spans = sorted(intervals)
    ends = [end for _, end in spans]
    require(all(end <= start for end, (start, _) in zip(ends, spans[1:])),
            "overlapping evaluator intervals")

    def duration(first, last):
        """Sum only the part of each interval inside [first, last)."""
        total = 0
        for i in range(bisect_right(ends, first), len(spans)):
            start, end = spans[i]
            if start >= last:
                break
            total += max(0, min(end, last) - max(start, first))
        return total / 1e6

    return duration


def summarize(events):
    """Join append sequences to verified source epochs and validate nested timers."""
    timings(events)  # Require complete observations, no dropped samples and restart.
    clock = next(e for e in events if e["event"] == "profile_clock")
    offset = clock["offset_ns"]
    origin = events[0]["origin"]
    stages = defaultdict(dict)
    due, seq, epochs, drains = {}, {}, {}, {}
    for event in events:
        kind = event["event"]
        if kind == "profile":
            for name, key, a, b in event["samples"]:
                if name in APPEND + PUBLISH + ("accepted", "driver_turn_wait", "derived_publish",
                                               "append", "publish_setup", "commit", "log_commit"):
                    require(key not in stages[name], f"duplicate {name} timer for {key}")
                    stages[name][key] = (a, b)
        elif kind == "drain":
            drains[event["phase"]] = event["t_ns"]
        elif kind in ("offered", "admitted", "observed"):
            key = event["phase"], event["request"]
            if kind == "offered":
                due[key] = event["due_ns"]
            elif kind == "admitted":
                require(key not in seq, "duplicate admission")
                seq[key] = event["sequence"]
            elif "source_ms" in event:
                epochs[key] = event["epoch"]
    require(due.keys() == seq.keys() == epochs.keys(), "missing receipt mapping")
    derived = stages["derived_publish"]
    evaluator = overlaps(derived.values())
    state = overlaps(stages[name][epoch] for epoch in derived for name in STATE)
    groups = defaultdict(list)
    for key, deadline in sorted(due.items(), key=lambda pair: pair[1]):
        epoch, sequence = epochs[key], seq[key]
        row = {}
        for index, parent, children in ((sequence, "append", APPEND), (epoch, "publish_setup", PUBLISH)):
            previous, end = stages[parent][index]
            for name in children:
                first, last = stages[name][index]
                require(previous <= first <= last <= end, f"{name} outside {parent}")
                row[name] = (last - first) / 1e6
                previous = last
        start, stop = stages["driver_turn_wait"][epoch]
        start = max(start, stages["accepted"][sequence][1])
        row["visible_wait"] = max(0, stop - start) / 1e6
        row["wait_in_derived"] = evaluator(start, stop)
        row["wait_in_derived_state"] = state(start, stop)
        for name, index in (("log_commit", sequence), ("commit", epoch)):
            a, b = stages[name][index]
            row[name] = (b - a) / 1e6
        row["latency"] = (stages["commit"][epoch][1] + offset - deadline) / 1e6
        groups[key[0]].append((deadline, row))
    result = {}
    for phase, entries in groups.items():
        def means(rows):
            """Use the same denominator for statement costs and wait overlap."""
            return {k: fmean(row[k] for _, row in rows) for k in rows[0][1]}

        result[phase] = dict(n=len(entries), start_ns=origin + entries[0][0],
                             end_ns=origin + drains[phase], mean_ms=means(entries),
                             blocks_ms=[means(entries[i:i + 100]) for i in range(0, len(entries), 100)])
    return result


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    print(json.dumps(summarize(list(trace(parser.parse_args().events))), indent=2))
