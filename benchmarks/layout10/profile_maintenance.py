"""Measure live publication during maintenance on a copy of a closed replay.

Use the original archive digests but a new instrumented wheel. Never open
the reference store with the engine. Round numbers reserve distinct request
IDs and timestamps, so a retry on a fresh copy measures actual writes.
"""

import argparse
from contextlib import closing, nullcontext
import fcntl
import json
from pathlib import Path
import shutil

from evidence import (Evidence, Requests, asset_inventory, benchmark_lock, check_status,
                      check_wheel, file_hash, sampled)
from inputs import ARCHIVE_ROWS, require
from profile_ingest import timings
from progress import report, trace
from replay import BLOCKED_CUT, flush, maintenance_trials, verify_sources
from wal import watch_wal


def reference(events, smoke, experiment=None):
    """Allow the known live partial-flush stop only after both full builds."""
    events = iter(events)
    env = next(events)
    require(env["event"] == "environment", "missing original environment")
    expected, verified, phases = [], set(), set()
    sealed = False
    last = env
    for last in events:
        kind = last["event"]
        if kind == "expected" and last["kind"] == "source":
            expected.append((last["low"], last["high"], last["streams"]))
        elif kind == "verified_derived":
            verified.add(last["name"])
        elif kind == "flush" and last["phase"] == "derived-seal":
            sealed = True
        elif kind == "offered":
            phases.add(last["phase"])
    require(expected, "missing source digests")
    if smoke:
        require(last["event"] == "reopened" and env.get("profile") != "full",
                "smoke mode requires a reopened small store")
    else:
        require(env["profile"] == "full" and sealed and verified == {"active", "candidate"},
                "missing full replay verification")
        require(sum(v[0] for _, _, part in expected for v in part.values()) == ARCHIVE_ROWS,
                "wrong reference row count")
        error = last.get("error", "")
        stopped = (last["event"] == "aborted" and error.startswith("Refused('")
                   and error.endswith("')") and BLOCKED_CUT.fullmatch(error[9:-2]))
        require(last["event"] == "reopened" or stopped, "unrelated replay failure")
    # The initial experiment measures only the first large retirement.
    # The rotated experiment adds three paired rounds after a strict drain.
    length = {"initial": 1, "rotate": 4, None: 1 if smoke else 3}[experiment]
    rounds = range(3, 3 + length)
    require(all(f"{label}-{i}" not in phases for i in rounds
                for label in ("idle", "settle", "prune")), "maintenance keys already used")
    return env, expected, rounds


def copy_store(source, dest):
    """Hold the engine owner lock until the private copy is complete."""
    require(not source.is_symlink(), "unexpected store link")
    with (source / "store.lock").open("rb") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        size = 0
        for path in source.rglob("*"):
            require(not path.is_symlink(), "unexpected link inside replay store")
            if path.is_file():
                size += path.stat().st_size
        require(shutil.disk_usage(dest.parent).free >= size + 65_000_000_000,
                "insufficient space for private copy and staging")
        shutil.copytree(source, dest)


def repeat(args):
    """Run 10 Hz controls and maintenance, drain, then recheck source digests."""
    from escapement import Engine

    original = args.source / "events.jsonl"
    env, expected, rounds = reference(trace(original), args.smoke, args.experiment)
    settings = env["settings"]
    provenance = check_wheel(Engine, args.wheel, settings)
    count = 5 if args.smoke else 1000
    seed = env.get("seed", 1213)
    require(not args.output.resolve().is_relative_to(args.source.resolve()), "nested output")
    with closing(Evidence(args.output)) as out:
        store = args.output / "store"
        out.log("environment", source=str(args.source.resolve()), original_sha=env["git_sha"],
                original_trace=file_hash(original), settings=settings, seed=seed, count=count,
                rounds=list(rounds), experiment=args.experiment, watch_wal=args.watch_wal,
                **provenance, **asset_inventory(args.output))
        try:
            copy_store(args.source / "store", store)
            out.log("copied")
            with Engine.open(store, **settings) as engine, sampled(engine, out):
                require(hasattr(engine._inner, "_drain_profile"), "build with replay-profile")
                initial = engine.status()["accepted"]
                flush(engine, out, "recovery-start")
                monitor = watch_wal(store, out) if args.watch_wal else nullcontext()
                with monitor, Requests(engine, out, 300) as requests:
                    if args.experiment == "rotate":
                        maintenance_trials(requests, seed, rounds[:1], count)
                        flush(engine, out, "after-retirement")
                        require(engine.status()["retired_files"] == 0, "retired files still pinned")
                        maintenance_trials(requests, seed, rounds[1:], count, rotate=True)
                    else:
                        maintenance_trials(requests, seed, rounds, count)
                flush(engine, out, "reclaim")
                final = engine.status()
                total = count * 3 * len(rounds)
                require(final["accepted"] == final["applied"] == initial + total
                        and len(out.sequences) == total and min(out.sequences) > initial,
                        "missing or reused receipt")
            with Engine.open(store, **settings) as reopened:
                verify_sources(reopened.snapshot(), expected, out)
                status = reopened.status()
                check_status(status)
                require(not status["change_log"] and status["applied"] == final["applied"],
                        "incomplete drain on reopen")
                out.log("reopened", status=status)
        except BaseException as error:
            out.log("aborted", error=repr(error))
            raise
    path = args.output / "events.jsonl"
    stats = report(trace(path))
    require(not stats["first_sampled_faults"] and not stats["issues"], "replay issues")
    require(len(stats["phases"]) == len(rounds) * 3 and all(
        phase["offered"] == count and not any(phase[key] for key in
            ("missing_source", "missing_built", "missing_cursor", "missing_confirmed"))
        for phase in stats["phases"].values()), "missing observations")
    results = timings(trace(path))
    results["progress"] = stats
    return results


def main():
    """Serialize the copy, timed trial and verification with other benchmarks."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--watch-wal", action="store_true",
                        help="observe DuckDB checkpoint WAL transitions on Linux")
    parser.add_argument("--experiment", choices=("initial", "rotate"),
                        help="one initial retirement trial or that trial followed by three rotated controls")
    args = parser.parse_args()
    with benchmark_lock():
        print(json.dumps(repeat(args), indent=2))


if __name__ == "__main__":
    main()
