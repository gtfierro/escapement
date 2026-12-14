"""Compare complete intervals of a live or finished derived build.

The replay emits cumulative process counters. A key already published
but still in the log counts toward throughput, and moving that key into
native storage must not count it a second time. Restrict samples to the
plan before verification, release and final sealing.
"""

import argparse
import json
from pathlib import Path

from inputs import require
from progress import trace


def difference(first, last):
    """Return work per interval, epoch and cut. Background timers can overlap."""
    seconds = (last["t_ns"] - first["t_ns"]) / 1e9
    before, after = first["status"], last["status"]

    def delta(field):
        """Take one difference of a monotone physical maintenance counter."""
        return after["upkeep"][field] - before["upkeep"][field]

    cuts = delta("cuts")
    epochs = after["published"] - before["published"]
    settled = delta("settled_rows")
    changes = settled + after["change_log"] - before["change_log"]
    hold = delta("swap_hold_ns") / 1e9
    wait = delta("swap_wait_ns") / 1e9
    return {
        "seconds": seconds, "changes_per_s": changes / seconds,
        "changes_per_epoch": changes / epochs if epochs else None,
        "cuts": cuts, "settled_per_cut": settled / cuts if cuts else None,
        "seconds_per_cut": delta("settle_ns") / 1e9 / cuts if cuts else None,
        "swap_hold_s": hold, "swap_wait_s": wait,
        "swap_hold_per_cut_s": hold / cuts if cuts and cuts == delta("swaps") else None,
        "parquet_rows": delta("parquet_rows"), "log_rows": after["change_log"],
        "instances_remaining": after["backfilling"]["instances_remaining"],
    }


def intervals(events, seconds=900):
    """Yield only full intervals with a build in progress at both endpoints."""
    require(seconds > 0, "interval must be positive")
    plan = first = None
    for event in events:
        kind = event["event"]
        if kind == "plan":
            plan, start, first = event["name"], event["t_ns"], None
        elif kind in ("derived", "aborted"):
            plan = None
        elif kind == "sample" and plan:
            if not event["status"]["backfilling"]:
                first = None
            elif first is None:
                first = event
            elif event["t_ns"] - first["t_ns"] >= seconds * 1e9:
                yield {"plan": plan, "end_s": (event["t_ns"] - start) / 1e9,
                       **difference(first, event)}
                first = event


def main():
    """Read the append-only trace, without a connection to the store."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--seconds", type=int, default=900)
    args = parser.parse_args()
    for entry in intervals(trace(args.events), args.seconds):
        print(json.dumps(entry))


if __name__ == "__main__":
    main()
