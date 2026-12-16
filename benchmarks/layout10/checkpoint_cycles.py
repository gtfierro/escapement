"""Measure recurring checkpoints and unclean reopen on a synthetic native span.

Seed once with fast_retire.seed and compare fresh copies serially. Keep
the full retirement wave under scheduled writes. A short idle control
sets a diagnostic budget only, never an acceptance result.
"""

from argparse import ArgumentParser, SUPPRESS
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys

from escapement import Engine

from evidence import Evidence, Requests, benchmark_lock, check_status, check_wheel, sampled
from fast_retire import GRACE, SEED, SETTINGS, seed, summarize
from inputs import ANCHOR, Digests, live, require
from profile_maintenance import copy_store
from progress import trace
from replay import flush, maintenance_trials
from retirement_controls import CONTROL, EXIT, native, recover, wal_bytes, wal_peak
from wal import watch_wal


def trial(args):
    """Check the effective policy and leave the drained WAL for another process."""
    wheel = check_wheel(Engine, args.wheel, SETTINGS)
    with closing(Evidence(args.output)) as out:
        store = out.root / "store"
        out.log("environment", origin=out.origin, settings=SETTINGS, seed=SEED,
                checkpoint_mib=args.checkpoint_mib, batches=args.batches, window=0,
                count=args.count, idle_count=args.idle_count, **wheel)
        copy_store(args.fixture, store)
        before = native(store)
        rows = 100_000 * args.batches
        require(before["retired"] == [rows] and len(before["kept"]) == 1
                and before["kept"][0][:3] == [0, rows * 2, rows]
                and not before["names"], "wrong starting inventory")
        out.log("copied", before=before)
        engine = Engine.open(store, **SETTINGS)
        samples, dropped = engine._inner._drain_profile()
        policy = [key for name, key, _, _ in samples if name == "catalog_open"]
        require(not dropped and policy == [args.checkpoint_mib], "incorrect checkpoint policy")
        with sampled(engine, out):
            with watch_wal(store, out), wal_peak(store, out), Requests(engine, out, 120) as requests:
                maintenance_trials(requests, SEED, [3], args.count, skip_settle=True,
                                   idle_count=args.idle_count)
                flush(engine, out, "reclaim")
        status = engine.status()
        check_status(status)
        writes = args.count + args.idle_count
        require(status["retention"] >= 2 and not status["change_log"]
                and status["accepted"] == status["applied"] == writes + 2
                and len(out.sequences) == writes, "incomplete drain")
        out.log("drained", status=status, wal=wal_bytes(store))
    # Keep the engine alive so clean close cannot checkpoint the tail.
    os._exit(EXIT)


def analyze(root):
    """Use only the completed trace so results survive disposable store removal."""
    events = list(trace(root / "events.jsonl"))
    env = events[0]
    result = summarize(events, env["batches"], env["count"], 0)
    require(result["idle_ms"]["n"] == env["idle_count"], "incomplete idle sample")
    result.update(checkpoint_mib=env["checkpoint_mib"], idle_count=env["idle_count"],
                  peak_wal=max(e["size"] for e in events if e["event"] == "wal_peak"),
                  recovery=next(e for e in events if e["event"] == "recovered"),
                  drain=next(e for e in events if e["event"] == "drain" and e["phase"] == "prune-3"))
    return result


def run(args):
    """Hold the host lock across the worker exit and verified reopen."""
    threshold = args.checkpoint_mib
    policy = "baseline" if threshold == 16 else f"checkpoint{threshold}"
    command = [sys.executable, "-B", __file__, *sys.argv[1:], "--worker"]
    require(not args.output.resolve().is_relative_to(args.fixture.resolve()), "nested output")
    with benchmark_lock():
        if not args.fixture.exists():
            seed(args.fixture, args.batches)
        child = subprocess.run(command, env={**os.environ, CONTROL: policy})
        require(child.returncode == EXIT, f"worker failed with status {child.returncode}")
        expected = Digests()
        for i in range(2):
            expected.add(live(SEED, i))
        before, after = recover(args.output, [(ANCHOR, ANCHOR + 2, expected.finish())])
        require(after["names"] == before["names"] + 2000, "missing retired names")
    result = analyze(args.output)
    (args.output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result), flush=True)
    require(not result["after_offers_ms"], "increase --count to cover the retirement wave")


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--batches", type=int, default=1100)
    parser.add_argument("--count", type=int, default=600)
    parser.add_argument("--idle-count", type=int, default=100)
    parser.add_argument("--checkpoint-mib", type=int, choices=(16, 64, 256), required=True)
    parser.add_argument("--worker", action="store_true", help=SUPPRESS)
    args = parser.parse_args()
    require(1 <= args.batches <= 1200 and 20 <= args.count <= 1000
            and 20 <= args.idle_count <= 1000, "fixture outside bounds")
    require(GRACE not in os.environ, "external grace override")
    if args.worker:
        trial(args)
    else:
        require(CONTROL not in os.environ, "external retirement override")
        run(args)
