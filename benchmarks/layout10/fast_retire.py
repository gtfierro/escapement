"""Exercise native retirement alongside scheduled writes in a fresh engine.

Seed just the physical derived inventory offline to avoid replaying an
archive or running cleaners. The engine creates the catalog, publishes
the live writes, advances retention and performs every deletion. This
diagnostic excludes sealed groups, activation and paused consumers.
"""

from argparse import ArgumentParser
from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, monotonic_ns

import duckdb
from escapement import Engine

from evidence import (Evidence, Requests, benchmark_lock, check_status, check_wheel,
                      distribution, sampled)
from inputs import live, require
from progress import trace
from pruning import diagnose
from replay import flush, maintenance_trials
from retirement import SCHEMA
from retirement_controls import CONTROL, native, verify_live
from retirement_summary import commit_delays, commit_trend
from wal import checkpoint_windows, watch_wal


SETTINGS = dict(memory_limit="4GB", workers=2, build_workers=2, seal_after=None, retention=None)
SEED = 1213
GRACE = "ESCAPEMENT_REPLAY_RECLAIM_GRACE_MS"


def seed(store, batches):
    """Place one retired and one active row per pair in a native span.

    The generated streams have equal length. Group by stream so the scan
    sees adjacent live and obsolete runs. Seed only a privately created,
    closed catalog. The derived names have no executor or active plan.
    """
    with Engine.open(store, **SETTINGS) as engine:
        for i in range(2):
            receipt = engine.write("seed", str(i), live(SEED, i))
            engine.snapshot(after=receipt, built=True)
        engine.flush()
        require(engine.status()["settled"] >= 2, "missing initial epochs")
    rows = 200_000 * batches
    with (store / "store.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with duckdb.connect(str(store / "catalog.duckdb"),
                            config={"threads": 4, "memory_limit": "4GB"}) as db:
            base = db.execute("SELECT next_id FROM stream_state").fetchone()[0]
            table = "native_" + "f" * 32
            db.execute(f"""
                BEGIN;
                INSERT INTO streams SELECT {base}+i, 'fixture/'||i, 'derived', 1,
                  CASE WHEN i%2=0 THEN 2 END FROM range(4000) t(i);
                UPDATE stream_state SET next_id=next_id+4000;
                CREATE TABLE {table} {SCHEMA};
                INSERT INTO spans VALUES ('derived', 0, {rows}, '{table}');
                INSERT INTO {table} SELECT {base}+i//{rows//4000},i,sin(i),NULL,1
                    FROM range({rows}) t(i);
                COMMIT; CHECKPOINT;
            """)
    before = native(store)
    require(before["retired"] == [rows//2] and before["kept"][0][2] == rows//2,
            "wrong initial inventory")
    return before


def summarize(events, batches, count, grace):
    """Separate arrivals during native cleanup from the idle part of pruning."""
    data = diagnose(events, (0, batches, 1))
    window = data["reclaim_windows"]["native"]
    first, last = window["start_ns"], window["end_ns"]
    phase = data["phases"]["prune-3"]
    budget = phase["budget_ms"]
    due = commit_delays(events, "prune-3")
    active = [ms for t, ms in due if first <= t < last]
    require(active and len(due) == count, "missing native overlap")
    idle = data["phases"]["idle-3"]["latency_ms"]
    waits = [(b-a)/1e6 for e in events if e["event"] == "profile"
             for n, _, a, b in e["samples"] if n == "reclaim_grace"]
    require(bool(grace) == bool(waits), "grace policy never exercised or wrong wheel")
    checkpoints, unmatched = checkpoint_windows(events)
    require(not unmatched, "incomplete WAL transitions")
    # Compare equal time intervals from the scheduled deadlines. Measuring
    # through commit would give slow writes more chances to hit a checkpoint.
    wal = data["phases"]["native"]["exposure"].get("wal", {})
    return dict(batches=batches, count=count, grace_ms=grace, budget_ms=budget,
                cleanup_ms=(last-first)/1e6, active=len(active),
                active_ms=distribution(active), idle_ms=idle,
                trend=commit_trend(due, first, last),
                wal_overlap=wal.get("overlapping", 0),
                wal_overlap_misses=wal.get("misses_overlapping", 0),
                active_misses=sum(ms > budget for ms in active),
                active_over_100ms=sum(ms > 100 for ms in active),
                near_wal=wal.get("fixed", 0), near_misses=wal.get("misses_fixed", 0),
                misses=phase["misses"], prune_ms=phase["latency_ms"],
                checkpoints=sum(first <= a < last for a, _ in checkpoints),
                yields=len(waits), yielded_ms=sum(waits),
                after_offers_ms=max(0, (last-due[-1][0])/1e6))


def run(args):
    """Verify a trial immediately and again after a clean restart."""
    started = monotonic()
    require(CONTROL not in os.environ and GRACE not in os.environ, "external overrides")
    os.environ[CONTROL] = "baseline" if args.checkpoint_mib == 16 else "checkpoint256"
    if args.grace:
        os.environ[GRACE] = str(args.grace)
    wheel = check_wheel(Engine, args.wheel, SETTINGS)
    with benchmark_lock(), closing(Evidence(args.output)) as out, TemporaryDirectory(dir=out.root) as temp:
        store = Path(temp) / "store"
        out.log("environment", origin=out.origin, checkpoint_mib=args.checkpoint_mib,
                settings=SETTINGS, grace=args.grace, batches=args.batches,
                count=args.count, seed=SEED, **wheel)
        before = seed(store, args.batches)
        out.log("seeded", inventory=before)
        with Engine.open(store, **SETTINGS) as engine, sampled(engine, out):
            with watch_wal(store, out), Requests(engine, out, 120) as requests:
                maintenance_trials(requests, SEED, [3], args.count, skip_settle=True)
                flush(engine, out, "reclaim")
            require(len(out.sequences) == args.count*2, "lost live write")
            # A high threshold defers checkpoint work until close. Account
            # for the WAL and close cost even when no live writes pay it.
            wal = sum(p.stat().st_size for p in store.glob("catalog.duckdb.wal*"))
            start = monotonic_ns()
        out.log("closed", wal=wal, start_ns=start - out.origin)
        with Engine.open(store, **SETTINGS) as engine:
            status = engine.status()
            check_status(status)
            require(status["retention"] >= 2 and not status["change_log"]
                    and status["accepted"] == status["applied"] == 2 + args.count*2,
                    "failed to drain or retire")
            verify_live(engine.snapshot(), SEED, args.count)
        after = native(store)
        require(before["kept"] == after["kept"] and not after["retired"]
                and after["names"] == before["names"] + 2000, "wrong surviving data")
        out.log("reopened", status=status, inventory=after)
    result = summarize(list(trace(out.root / "events.jsonl")), args.batches, args.count, args.grace)
    result["elapsed_s"] = monotonic() - started
    (out.root / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--batches", type=int, default=100)
    parser.add_argument("--count", type=int, default=60)
    parser.add_argument("--grace", type=int, choices=(0, 25, 50), default=0)
    parser.add_argument("--checkpoint-mib", type=int, choices=(16, 256), default=16)
    args = parser.parse_args()
    require(1 <= args.batches <= 300 and 20 <= args.count <= 1000, "fixture outside bounds")
    run(args)
