"""Separate SQL, durable commit and auto-checkpoint costs in fast_retire trials.

The private probe writes monotonic DuckDB intervals at process exit. Align
them with the normal replay trace, checking that the measured commits
account for every native batch. Nested timings are wall times, not CPU.
"""
from argparse import ArgumentParser
from collections import Counter, defaultdict
import csv
import json
from pathlib import Path
from statistics import fmean

from inputs import require
from progress import trace
from pruning import diagnose, exposure
from reader_profile import APPEND
from retirement_summary import commit_delays


def transactions(spans):
    """Group WAL acquisition through commit and optional checkpoint by thread.

    DuckDB can dispatch successive calls on one connection to different
    workers. A single synchronous commit stays on one thread. Ignore
    read-only commits and keep fsync inside commit separate from the syncs
    performed later by the checkpoint.
    """
    current, completed = {}, []
    for start, end, tid, stage in sorted(spans):
        require(start <= end, "backwards probe timer")
        if stage == "wal_lock":
            current[tid] = dict(start=start, lock=end-start, sync=0, write=0, checkpoint=0)
            continue
        tx = current.get(tid)
        if not tx:
            continue
        if stage == "wal_write":
            tx["write"] = end-start
        elif stage == "commit":
            if "end" in tx:
                del current[tid]
                continue
            tx.update(end=end, commit=end-start, committing=start, finish=end)
            completed.append(tx)
        elif stage == "sync" and "end" in tx and tx["committing"] <= start <= end <= tx["end"]:
            tx["sync"] += end-start
        elif stage == "checkpoint" and "end" in tx:
            tx.update(checkpoint=end-start, finish=end)
    return completed


def attribute(stages, spans):
    """Match complete native operations, including checkpoints, to Rust calls.

    Concurrent Rust calls sometimes nest. Match calls with one possible
    transaction first, then remove that transaction from enclosing calls.
    Reject ambiguity instead of guessing from duration or worker identity.
    """
    parents = ("native_commit", "log_commit", "commit", "derived_commit")
    txs = transactions(spans)
    pending = {(label, i): {j for j, tx in enumerate(txs)
                            if a <= tx["start"] and tx["finish"] <= b}
               for label in parents for i, (a, b) in enumerate(stages[label])}
    owned, used = {}, set()
    while pending:
        before = len(pending)
        for key, candidates in list(pending.items()):
            candidates -= used
            require(candidates, f"missing {key[0]} transaction")
            if len(candidates) == 1:
                index = candidates.pop()
                used.add(index)
                owned[key] = txs[index]
                del pending[key]
        require(len(pending) < before, "ambiguous commit attribution")
    # Settlement can issue several commits. Identify only its checkpoints.
    for j, tx in enumerate(txs):
        if j not in used and tx["checkpoint"] and any(
                a <= tx["start"] and tx["finish"] <= b for a, b in stages["settlement"]):
            owned["settlement", j] = tx
    return owned


def storage_waits(stages, spans, lo, hi):
    """Locate long storage lock acquisitions relative to the statement timers.

    A maintenance commit can enclose a live INSERT. Record temporal
    containment separately from the thread that is running the checkpoint.
    """
    calls = ("append_insert", "append_update_state", "publish_update_state", "native_delete")
    checkpoints = [(a, b, t) for a, b, t, kind in spans if kind == "checkpoint"]
    result = {}
    for lock in ("vacuum_lock", "checkpoint_lock", "wal_lock"):
        waits = [(a, b, t) for a, b, t, kind in spans if kind == lock and lo <= a < hi]
        if waits:
            result[lock] = dict(
                n=len(waits), max_ms=max(b-a for a, b, _ in waits)/1e6,
                long=[dict(ms=(b-a)/1e6,
                           statements=[k for k in calls if any(x <= a and b <= y for x, y in stages[k])],
                           other_checkpoint=any(x < b and a < y and tid != t for x, y, tid in checkpoints))
                      for a, b, t in waits if b-a >= 10_000_000])
    return result


def measure(root):
    """Audit a verified single-span trial and report comparable costs in ms."""
    events = list(trace(root / "events.jsonl"))
    env = events[0]
    batches = env["batches"]
    result = diagnose(events, (0, batches, 1))
    offset = next(e["offset_ns"] for e in events if e["event"] == "profile_clock")
    closed = next(e for e in events if e["event"] == "closed")
    stages = defaultdict(list)
    for e in events:
        if e["event"] == "profile":
            for label, key, start, end in e["samples"]:
                if label == "catalog_open":
                    require(key == env["checkpoint_mib"], "wrong checkpoint threshold")
                stages[label].append((start+offset, end+offset))
    require(len(stages["catalog_open"]) == 1 and len(stages["native_delete"]) ==
            len(stages["native_commit"]) == batches, "incomplete native timings")
    costs = []
    for (a, b), (d, c), (start, end) in zip(stages["reclaim"], stages["native_delete"],
                                            stages["native_commit"]):
        require(a <= d < c == start < end <= b, "invalid nested native timers")
        costs.append(dict(setup=d-a, delete=c-d, finish=end-start, release=b-end, step=b-a))

    with (root / "duck.csv").open() as f:
        spans = [(int(a)-env["origin"], int(b)-env["origin"], int(tid), stage)
                 for stage, tid, a, b in csv.reader(f)]
    owned = attribute(stages, spans)
    lo, hi = stages["reclaim"][0][0], stages["reclaim"][batches-1][1]
    checkpoints = [(a, b) for a, b, _, label in spans if label == "checkpoint" and lo <= a < hi]
    owners = Counter(label for (label, _), tx in owned.items()
                     if tx["checkpoint"] and lo <= tx["finish"]-tx["checkpoint"] < hi)
    require(sum(owners.values()) == len(checkpoints), "unassigned checkpoint")
    require(env["checkpoint_mib"] != 256 or not checkpoints, "checkpoint in deferred control")
    phase = result["phases"]["native"]
    active = [(t, t + round(ms*1e6), dict(latency=ms))
              for t, ms in commit_delays(events, "prune-3") if lo <= t < hi]
    near = exposure(active, phase["budget_ms"], checkpoints)
    calls = {}
    for label in ("native_commit", "log_commit", "commit"):
        txs = [owned[label, i] for i, (a, _) in enumerate(stages[label]) if lo <= a < hi]
        calls[label] = {key: fmean(tx[key] for tx in txs)/1e6
                        for key in ("lock", "write", "commit", "sync", "checkpoint")}
    append = {label: fmean((b-a)/1e6 for a, b in stages[label] if lo <= a < hi)
              for label in APPEND}
    # Keep the denominator explicit. An arrival near the last delete can
    # start inserting after cleanup, so the two counts need not coincide.
    inserts = [(a, b) for a, b in stages["append_insert"] if lo <= a < hi]
    vacuum = [(x, y) for x, y, _, lock in spans if lock == "vacuum_lock"]
    insert_wait = sum(y-x for x, y in vacuum if any(a <= x and y <= b for a, b in inserts))
    return dict(run=root.name, threshold=env["checkpoint_mib"], grace=env["grace"],
                inserts=len(inserts), insert_vacuum_ms=insert_wait/1e6 if vacuum else None,
                active=len(active), misses=phase["misses"], budget_ms=phase["budget_ms"],
                all_misses=result["phases"]["prune-3"]["misses"], near=near["fixed"],
                near_misses=near["misses_fixed"], checkpoint_owners=owners,
                checkpoint_ms=[(b-a)/1e6 for a, b in checkpoints],
                native_ms={key: fmean(row[key] for row in costs)/1e6 for key in costs[0]},
                calls_ms=calls, append_ms=append, active_ms=phase["mean_ms"],
                locks=storage_waits(stages, spans, lo, hi),
                idle_ms=result["phases"]["idle-3"]["mean_ms"], cleanup_ms=(hi-lo)/1e6,
                close_ms=(closed["t_ns"]-closed["start_ns"])/1e6, wal_mib=closed["wal"]/2**20)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("trials", nargs="+", type=Path)
    print(json.dumps([measure(p) for p in parser.parse_args().trials], indent=2))
