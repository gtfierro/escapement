"""Audit a completed retirement matrix and emit one CSV row per paired trial.

Report p99 over the entire scheduled phase, including any time left after
cleanup. Also retain native exposure counts since a smaller delete batch
can extend the period with competing work without changing its intensity.
"""

import argparse
import csv
import json
from pathlib import Path
import sys

from inputs import ARCHIVE_ROWS, require
from profile_ingest import timings
from progress import trace
from retirement_controls import POLICIES
from wal import checkpoint_windows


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
    require(live["overlapping_requests"]["prune-3"] > 0, "no advancing prune overlap")
    require(events[-1]["event"] == "reopened", "missing restart")
    policy = result["policy"]
    require(policy == events[0]["policy"], "policy mismatch")
    windows = result["reclaim_windows"]
    start, end = windows["sealed"]["start_ns"], windows["names"]["end_ns"]
    low, high = windows["native"]["start_ns"], windows["native"]["end_ns"]
    pairs, unmatched = checkpoint_windows(events)
    require(not unmatched, "unpaired WAL event")
    during = [(a, b) for a, b in pairs if low <= a < high]
    require(during, "no checkpoint notifications during deletion")
    drain = next(e for e in events if e["event"] == "drain" and e["phase"] == "prune-3")
    flush = next(e for e in events if e["event"] == "flush" and e["phase"] == "reclaim")
    first = min(e["due_ns"] for e in events if e["event"] == "offered" and e["phase"] == "prune-3")
    require(first <= start and end <= flush["end_ns"], "cleanup outside measured workload")
    peak_log = max(e["status"]["change_log"] for e in events if e["event"] == "sample"
                   and first <= e["t_ns"] <= flush["end_ns"])
    sampled = result["progress"]["sampled_peaks"]
    recovery = result["recovery"]
    wal = native["exposure"]["wal"]
    return dict(policy=policy, idle_ms=idle["p50"], idle_p99_ms=idle["p99"],
                p99_ms=prune["latency_ms"]["p99"], target_ms=prune["budget_ms"],
                ratio=live["commit_p99_over_idle_p50"]["prune-3"],
                misses=prune["misses"], prune_hz=drain["completed_hz"],
                overlap=live["overlapping_requests"]["prune-3"],
                cleanup_s=(end-start)/1e9, native_s=(high-low)/1e9,
                after_drain_s=max(0, end-drain["t_ns"])/1e9, flush_ms=flush["ms"],
                peak_log=peak_log, max_wait_ms=result["maintenance_ms"]["prune_wait"]["max"],
                steps=windows["native"]["steps"],
                native_step_ms=windows["native"]["active_ms"] / windows["native"]["steps"],
                native_n=native["latency_ms"]["n"],
                native_misses=native["misses"], native_p99_ms=native["latency_ms"]["p99"],
                checkpoints=len(during), coalesced=sum(a == b for a, b in during),
                observed_s=sum(b-a for a, b in during)/1e9,
                max_checkpoint_ms=max(b-a for a, b in during)/1e6,
                near_wal=wal["fixed"], near_misses=wal["misses_fixed"],
                peak_wal_mib=result["peak_wal"]/2**20, restart_wal_mib=recovery["wal"]/2**20,
                catalog_ms=recovery["catalog_ms"], open_ms=recovery["ms"],
                rss_gib=sampled["rss_bytes"]/2**30, disk_gib=sampled["disk_bytes"]/2**30)


def compare(root):
    """Accept only matching input, settings, wheel and seed for all nine runs."""
    identity = None
    policies = list(POLICIES)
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
    rows = list(compare(parser.parse_args().directory))
    writer = csv.DictWriter(sys.stdout, fieldnames=list(rows[0]))
    writer.writeheader()
    writer.writerows(rows)
