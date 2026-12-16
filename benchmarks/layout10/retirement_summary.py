"""Audit a completed retirement matrix and emit one CSV row per paired trial.

Report p99 over the entire scheduled phase, including any time left after
cleanup. Also retain native exposure counts since a smaller delete batch
can extend the period with competing work without changing its intensity.
"""

import argparse
from bisect import bisect_right
import csv
import json
from pathlib import Path
import sys

from evidence import distribution
from inputs import ARCHIVE_ROWS, require
from profile_ingest import timings
from progress import trace
from retirement_controls import POLICIES, READERS, READER_TRIALS, REBUILDS
from wal import checkpoint_windows


def workspace(events, native_start, native_end):
    """Check reader lifetime and quantify space while old storage is retained.

    Native samples cover the catalog and WAL only. Full footprints include
    Parquet files and spill. Keep these separate because unlinking a retired
    file can hide a simultaneous increase in the catalog.
    """
    policy = events[0]["policy"]
    samples = [e for e in events if e["event"] == "workspace"]
    initial = next(e for e in events if e["event"] == "initial_space")
    after = next(e for e in events if e["event"] == "after_space")
    held = [e for e in events if e["event"] == "held"]
    require(len(held) == int(policy.endswith("-held") or policy in ("scan", "resume")),
            "unexpected reader state")
    if held:
        pin = next(e for e in events if e["event"] == "pinned")
        released = next(e for e in events if e["event"] == "released")
        files = held[0]["status"]["retired_files"]
        # Archived rebuild controls predate the explicit reader mode.
        mode = pin.get("mode", "scan") if policy.endswith("-held") else policy
        require(pin["t_ns"] < native_start < native_end < held[0]["t_ns"] < released["t_ns"]
                and pin["rows"] == released["rows"] and (files == 0 if mode == "resume" else files >= 178),
                "reader did not span native retirement")
    offset = next(e["offset_ns"] for e in events if e["event"] == "profile_clock")
    steps = [(b - a) / 1e6 for e in events if e["event"] == "profile"
             for stage, _, a, b in e["samples"] if stage == "reclaim"
             and native_start <= a + offset and b + offset <= native_end]
    require(len(steps) == (2 if policy.startswith("rebuild") else 1211),
            "wrong physical policy")
    return dict(longest_native_ms=max(steps),
                fast_rss_gib=max(e["rss"] for e in samples) / 2**30,
                native_growth_mib=(max(e["native"] for e in samples) - samples[0]["native"]) / 2**20,
                held_rows=pin["rows"] if held else 0,
                held_files=held[0]["status"]["retired_files"] if held else 0,
                parquet_freed_mib=(held[0]["parquet_bytes"] - after["parquet_bytes"]) / 2**20
                if held else 0,
                initial_gib=initial["disk_bytes"] / 2**30, after_gib=after["disk_bytes"] / 2**30)


def commit_delays(events, phase):
    """Order native commit latencies by scheduled arrival, including overdue writes."""
    offset = next(e["offset_ns"] for e in events if e["event"] == "profile_clock")
    commits = {epoch: finish + offset for e in events if e["event"] == "profile"
               for stage, epoch, _, finish in e["samples"] if stage == "commit"}
    due = {e["request"]: e["due_ns"] for e in events
           if e["event"] == "offered" and e["phase"] == phase}
    observed = {e["request"]: commits[e["epoch"]] for e in events
                if e["event"] == "observed" and e["phase"] == phase and "source_ms" in e}
    require(observed.keys() == due.keys(), "incomplete commit observations")
    return sorted((start, (observed[key] - start) / 1e6) for key, start in due.items())


def commit_trend(delays, start, end):
    """Track outstanding scheduled writes and latency across one cleanup wave.

    Use sorted deadlines, including late submissions. Count all requests
    in a shared publication as complete at its commit, even when that
    coincides with the next deadline. This is client-visible lag, not
    the length of an internal queue.
    """
    finishes = sorted(due + round(ms * 1e6) for due, ms in delays)
    peak = max(i - bisect_right(finishes, due)
               for i, (due, _) in enumerate(delays, start=1))
    thirds = [[], [], []]
    after = []
    for due, ms in delays:
        if start <= due < end:
            thirds[3 * (due - start) // (end - start)].append(ms)
        elif due >= end:
            after.append(ms)
    return dict(peak_outstanding=peak, active_thirds_ms=list(map(distribution, thirds)),
                after_ms=distribution(after))


def tail_after_cleanup(events, end, budget):
    """Exclude writes scheduled before the last physical commit, even if they ran late."""
    delays = [ms for due, ms in commit_delays(events, "prune-3") if due >= end]
    return dict(post_n=len(delays), post_misses=sum(d > budget for d in delays))


def reader_checks(events, end, budget):
    """Reject early release or a physical pin in the lease-only control.

    The last 300 pruning offers test the lingering effect while callers
    still request pruning. The two subsequent windows have no manual calls.
    Compare to the same 100 ms period as well as each run's own idle budget.
    """
    policy = events[0]["policy"]
    markers = {e["event"]: e for e in events if e["event"] in
               ("control", "pinned", "before_release", "released", "after_release")}
    scan = policy == "scan"
    held = markers["pinned" if scan or policy == "resume" else "control"]
    before, after = markers["before_release"], markers["after_release"]
    release = markers["released"]
    require(held.get("mode", "scan") == policy and held["rows"] == release["rows"]
            and held["t_ns"] < end < before["t_ns"] < release["t_ns"] < after["t_ns"],
            "incorrect reader lifetime")
    floor = before["status"]["retention"]
    require(floor > held["epoch"] if policy == "none" else floor == held["epoch"],
            "unexpected retention floor")
    files = before["status"]["retired_files"]
    require((files >= 178 if scan else files == 0) and not after["status"]["retired_files"],
            "incorrect physical pin")
    result = dict(advances=sum(e["actual"] > e["previous"] for e in events if e["event"] == "pruned"),
                  before_wal_mib=before["wal"] / 2**20, after_wal_mib=after["wal"] / 2**20)
    for label, start, stop, size in (
        ("idle", held["t_ns"], end, 1000), ("prune", held["t_ns"], before["t_ns"], 1000),
        ("tail", end, before["t_ns"], 300), ("before", before["t_ns"], release["t_ns"], 500),
        ("after", after["t_ns"], events[-1]["t_ns"], 500),
    ):
        phase = ("prune" if label == "tail" else label) + "-3"
        rows = commit_delays(events, phase)
        if label == "tail":
            rows = rows[-size:]
        drain = next(e for e in events if e["event"] == "drain" and e["phase"] == phase)
        require(len(rows) == size and start < rows[0][0] < drain["t_ns"] < stop
                and all(due == rows[0][0] + i * 100_000_000 for i, (due, _) in enumerate(rows)),
                f"unmatched {label} window")
        delays = [ms for _, ms in rows]
        stats = distribution(delays)
        for key in ("p50", "p99"):
            result[f"{label}_{key}"] = stats[key]
        result[f"{label}_over_period"] = sum(ms > 100 for ms in delays)
        result[f"{label}_over_budget"] = sum(ms > budget for ms in delays)
    return result


def measurement(events, result):
    """Validate one full trace and align native steps and WAL transitions."""
    live = timings(events)
    phases = result["phases"]
    idle = phases["idle-3"]["latency_ms"]
    prune = phases["prune-3"]
    native = phases["native"]
    require(prune["latency_ms"]["n"] == idle["n"] == 1000, "incomplete trial")
    require(result["progress"]["source_rows_read_including_reopen"] == ARCHIVE_ROWS,
            "missing source verification")
    advancing = live.get("overlapping_requests", {}).get("prune-3", 0)
    # A held lease can limit retention to its first advance. Report the
    # actual count and independently require writes during physical work.
    require(advancing or events[0]["policy"].endswith("-held")
            or events[0]["policy"] in ("lease", "scan", "resume"), "no advancing prune overlap")
    require(events[-1]["event"] == "reopened", "missing restart")
    policy = result["policy"]
    require(policy == events[0]["policy"], "policy mismatch")
    windows = result["reclaim_windows"]
    start, end = windows["sealed"]["start_ns"], windows["names"]["end_ns"]
    low, high = windows["native"]["start_ns"], windows["native"]["end_ns"]
    pairs, unmatched = checkpoint_windows(events)
    require(not unmatched, "unpaired WAL event")
    during = [(a, b) for a, b in pairs if low <= a < high]
    if policy in POLICIES:
        require(during, "no checkpoint notifications during deletion")
    drain = next(e for e in events if e["event"] == "drain" and e["phase"] == "prune-3")
    flush = next(e for e in events if e["event"] == "flush" and e["phase"] == "reclaim")
    first = min(e["due_ns"] for e in events if e["event"] == "offered" and e["phase"] == "prune-3")
    require(first <= start and end <= flush["end_ns"], "cleanup outside measured workload")
    peak_log = max(e["status"]["change_log"] for e in events if e["event"] == "sample"
                   and first <= e["t_ns"] <= flush["end_ns"])
    sampled = result["progress"]["sampled_peaks"]
    recovery = result["recovery"]
    wal = native["exposure"].get("wal", {"fixed": 0, "misses_fixed": 0})
    extra = workspace(events, low, high) if any(e["event"] == "workspace" for e in events) else {}
    if extra:
        extra.update(tail_after_cleanup(events, end, prune["budget_ms"]))
    if policy in READER_TRIALS:
        extra.update(reader_checks(events, end, prune["budget_ms"]))
    return dict(policy=policy, idle_ms=idle["p50"], idle_p99_ms=idle["p99"],
                p99_ms=prune["latency_ms"]["p99"], target_ms=prune["budget_ms"],
                ratio=live["commit_p99_over_idle_p50"]["prune-3"],
                misses=prune["misses"], prune_hz=drain["completed_hz"],
                overlap=advancing,
                cleanup_s=(end-start)/1e9, native_s=(high-low)/1e9,
                after_drain_s=max(0, end-drain["t_ns"])/1e9, flush_ms=flush["ms"],
                peak_log=peak_log, max_wait_ms=result["maintenance_ms"]["prune_wait"]["max"],
                steps=windows["native"]["steps"],
                native_step_ms=windows["native"]["active_ms"] / windows["native"]["steps"],
                native_n=native["latency_ms"]["n"],
                native_misses=native["misses"], native_p99_ms=native["latency_ms"]["p99"],
                checkpoints=len(during), coalesced=sum(a == b for a, b in during),
                observed_s=sum(b-a for a, b in during)/1e9,
                max_checkpoint_ms=max((b-a for a, b in during), default=0)/1e6,
                near_wal=wal["fixed"], near_misses=wal["misses_fixed"],
                peak_wal_mib=result["peak_wal"]/2**20, restart_wal_mib=recovery["wal"]/2**20,
                catalog_ms=recovery["catalog_ms"], open_ms=recovery["ms"],
                rss_gib=sampled["rss_bytes"]/2**30, disk_gib=sampled["disk_bytes"]/2**30, **extra)


def compare(root, rebuild=False, readers=False):
    """Accept only matching input, settings, wheel and seed across all runs."""
    identity = None
    policies = list(READERS if readers else REBUILDS if rebuild else POLICIES)
    if readers and (root / "1-scan").exists():
        require(not (root / "1-resume").exists(), "mixed reader controls")
        policies[policies.index("resume")] = "scan"
    for i in range(3):
        for policy in policies[i:] + policies[:i]:
            run = root / f"{i + 1}-{policy}"
            events = list(trace(run / "events.jsonl"))
            env = events[0]
            key = tuple(env[k] for k in
                        ("original_trace", "settings", "seed", "wheel_sha256", "host"))
            if identity is None:
                identity = key
            require(key == identity and policy == env["policy"], "mismatched runs")
            yield dict(round=i + 1, **measurement(events, json.loads((run / "result.json").read_text())))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    matrix = parser.add_mutually_exclusive_group()
    matrix.add_argument("--single", action="store_true",
                        help="summarize a verified run directory containing events.jsonl")
    matrix.add_argument("--rebuild", action="store_true")
    matrix.add_argument("--readers", action="store_true")
    args = parser.parse_args()
    if args.single:
        events = list(trace(args.directory / "events.jsonl"))
        rows = [measurement(events, json.loads((args.directory / "result.json").read_text()))]
    else:
        rows = list(compare(args.directory, args.rebuild, args.readers))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
