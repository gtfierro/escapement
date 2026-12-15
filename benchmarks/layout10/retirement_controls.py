"""Run a single-factor retirement comparison on fresh, private store copies.

The parent holds the benchmark lock throughout the series. Each worker
copies its input under the store lock and exits deliberately after a
durable drain, leaving DuckDB's WAL for the parent to recover. No trial
opens the original in Escapement. Preserve failed stores for inspection.
"""

from argparse import ArgumentParser
from contextlib import closing, contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from threading import Event, Thread
from time import monotonic_ns

from evidence import (Evidence, Requests, asset_inventory, benchmark_lock, check_status,
                      check_wheel, file_hash, sampled)
from inputs import Digests, live, require, snapshot_digest
from profile_maintenance import copy_store, reference
from progress import report, trace
from pruning import diagnose
from replay import flush, maintenance_trials, verify_sources
from wal import watch_wal

POLICIES = {"baseline": (16, 100_000), "checkpoint64": (64, 100_000), "delete50k": (16, 50_000)}
CONTROL = "ESCAPEMENT_REPLAY_RETIREMENT"
EXIT = 87


def wal_bytes(store):
    """Count both WALs when new commits arrive during a checkpoint."""
    total = 0
    for name in ("catalog.duckdb.wal", "catalog.duckdb.wal.checkpoint"):
        try:
            total += (store / name).stat().st_size
        except FileNotFoundError:
            pass
    return total


@contextmanager
def wal_peak(store, out):
    """Measure logical WAL size independently of file event delivery."""
    stop = Event()

    def sample():
        """Emit only new peaks to limit trace traffic in the timed worker."""
        peak = -1
        try:
            while not stop.is_set():
                size = wal_bytes(store)
                if size > peak:
                    peak = size
                    out.log("wal_peak", size=size)
                stop.wait(0.01)
        except Exception as error:
            out.abort(error)

    worker = Thread(target=sample)
    worker.start()
    try:
        yield
    finally:
        stop.set()
        worker.join()
    out.check()


def native(store):
    """Fingerprint live and expired derived versions before and after recovery."""
    import duckdb

    with (store / "store.lock").open("rb") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(not wal_bytes(store), "unexpected WAL on a closed copy")
        with duckdb.connect(str(store / "catalog.duckdb"), read_only=True,
                            config={"threads": 4, "memory_limit": "4GB"}) as db:
            spans = db.execute("""SELECT lo,hi,native_table FROM spans
                WHERE native_table IS NOT NULL AND kind='derived' ORDER BY lo""").fetchall()
            kept, retired = [], []
            for lo, hi, table in spans:
                require(re.fullmatch("native_[0-9a-f]{32}", table), "invalid native name")
                groups = db.execute(f"""SELECT s.until IS NULL, count(*),
                    bit_xor(hash(t.stream,t.event_time,t.value,t.text,t.since)),
                    sum(hash(t.stream,t.event_time,t.value,t.text,t.since)::HUGEINT)
                    FROM {table} t LEFT JOIN streams s ON s.id=t.stream GROUP BY 1""").fetchall()
                for active, rows, xor, total in groups:
                    if active:
                        kept.append([lo, hi, rows, xor, total])
                    else:
                        retired.append(rows)
            names = db.execute("SELECT count(*) FROM retired_names").fetchone()[0]
            return dict(kept=kept, retired=retired, names=names)


def trial(args):
    """Exit without closing only after checking that all live writes drained."""
    from escapement import Engine

    source = args.source / "events.jsonl"
    env, _, rounds = reference(trace(source), args.smoke, "initial")
    settings = env["settings"]
    wheel = check_wheel(Engine, args.wheel, settings)
    seed = env.get("seed", 1213)
    count = 5 if args.smoke else 1000
    with closing(Evidence(args.output)) as out:
        store = out.root / "store"
        out.log("environment", origin=out.origin, original_trace=file_hash(source),
                settings=settings, seed=seed, count=count, policy=args.worker,
                **wheel, **asset_inventory(args.output))
        copy_store(args.source / "store", store)
        before = native(store)
        out.log("copied", before=before)
        engine = Engine.open(store, **settings)
        samples, dropped = engine._inner._drain_profile()
        check = [key for name, key, _, _ in samples if name == "catalog_open"]
        require(not dropped and check == [POLICIES[args.worker][0]], "wrong replay wheel or policy")
        initial = engine.status()["accepted"]
        with sampled(engine, out):
            flush(engine, out, "recovery-start")
            with watch_wal(store, out), wal_peak(store, out), Requests(engine, out, 300) as requests:
                maintenance_trials(requests, seed, rounds, count, skip_settle=True)
            flush(engine, out, "reclaim")
        status = engine.status()
        check_status(status)
        require(status["accepted"] == status["applied"] == initial + 2 * count
                and len(out.sequences) == 2 * count and min(out.sequences) > initial
                and status["settled"] == status["published"] and not status["retired_files"],
                "incomplete trial")
        out.log("drained", status=status, wal=wal_bytes(store))
    # Keep the engine alive through process exit. A graceful close can
    # checkpoint on detach and remove the recovery work under test.
    os._exit(EXIT)


def verify_live(snapshot, seed, count):
    """Recompute all new rows after restart, outside the measured recovery time."""
    for offset in (400_000, 404_000):
        expected = Digests()
        for i in range(count):
            expected.add(live(seed, offset + i))
        low = live(seed, offset).column("time")[0].as_py()
        actual = snapshot_digest(snapshot, list(expected.counts), low, low + count)
        require(actual == expected.finish(), "recovered live digest mismatch")


def recover(root, expected):
    """Separate catalog open from full engine open including segment verification."""
    from escapement import Engine

    store = root / "store"
    path = root / "events.jsonl"
    events = list(trace(path))
    env, last = events[0], events[-1]
    require(last["event"] == "drained", "worker exited before drain")
    before = next(e["before"] for e in events if e["event"] == "copied")
    with closing(Evidence(root / "recovery")) as out:
        out.origin = env["origin"]
        size = wal_bytes(store)
        start = monotonic_ns()
        with Engine.open(store, **env["settings"]) as engine:
            elapsed = (monotonic_ns() - start) / 1e6
            samples, dropped = engine._inner._drain_profile()
            times = [(b - a) / 1e6 for name, _, a, b in samples if name == "catalog_open"]
            require(len(times) == 1 and not dropped, "missing catalog open timer")
            status = engine.status()
            check_status(status)
            require(all(status[k] == last["status"][k] for k in
                        ("accepted", "applied", "published", "settled", "retention"))
                    and not status["change_log"] and not status["retired_files"], "lost frontier")
            out.log("recovered", ms=elapsed, catalog_ms=times[0], wal=size)
            snapshot = engine.snapshot()
            verify_live(snapshot, env["seed"], env["count"])
            verify_sources(snapshot, expected, out)
            del snapshot
        after = native(store)
        require(not after["retired"] and before["kept"] == after["kept"], "native data changed")
        out.log("reopened", status=status, after=after)
    with path.open("ab") as dest, (root / "recovery/events.jsonl").open("rb") as source:
        shutil.copyfileobj(source, dest)
    return before, after


def analyze(root, before, after, smoke):
    """Require full coverage, including the independently expected native step count."""
    events = list(trace(root / "events.jsonl"))
    env = events[0]
    stats = report(events)
    require(not stats["first_sampled_faults"] and not stats["issues"], "replay issue")
    require(len(stats["phases"]) == 2 and all(
        p["offered"] == env["count"] and not any(p[k] for k in
            ("missing_source", "missing_built", "missing_cursor", "missing_confirmed"))
        for p in stats["phases"].values()), "incomplete observations")
    limit = POLICIES[env["policy"]][1]
    native_steps = sum((n + limit - 1) // limit for n in before["retired"])
    if not smoke:
        require(sum(before["retired"]) == 121_005_877 and after["names"] - before["names"] == 30_081,
                "unexpected retirement inventory")
    data = diagnose(events, None if smoke else (178, native_steps, 8))
    data["progress"] = stats
    data["recovery"] = next(e for e in events if e["event"] == "recovered")
    data["peak_wal"] = max(e["size"] for e in events if e["event"] == "wal_peak")
    data["policy"] = env["policy"]
    (root / "result.json").write_text(json.dumps(data, indent=2) + "\n")
    return data


def series(args):
    """Rotate three policies. Delete only successful private copies while locked."""
    require(CONTROL not in os.environ, "set the policy only inside the disposable worker")
    _, expected, _ = reference(trace(args.source / "events.jsonl"), args.smoke, "initial")
    require(not args.output.resolve().is_relative_to(args.source.resolve()), "nested output")
    args.output.mkdir()
    names = list(POLICIES)
    for repeat in range(1 if args.smoke else 3):
        for name in names[repeat:] + names[:repeat]:
            root = args.output / f"{repeat + 1}-{name}"
            print("starting", root, flush=True)
            command = ["uv", "run", "--no-cache", "--offline", "--no-project", "--python",
                       sys.executable, "python", "-B", __file__, "--worker", name, "--source",
                       str(args.source), "--wheel", str(args.wheel), "--output", str(root)]
            if args.smoke:
                command.append("--smoke")
            result = subprocess.run(command, env={**os.environ, CONTROL: name})
            require(result.returncode == EXIT, f"worker failed with status {result.returncode}")
            before, after = recover(root, expected)
            data = analyze(root, before, after, args.smoke)
            print("verified", root.name, data["phases"]["prune-3"]["latency_ms"],
                  data["recovery"], flush=True)
            store = root / "store"
            require(not store.is_symlink() and (store / "catalog.duckdb").is_file(), "wrong copy")
            with (store / "store.lock").open("rb") as owner:
                fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
                shutil.rmtree(store)


if __name__ == "__main__":
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true")
    parser.add_argument("--worker", choices=POLICIES, help="internal worker for a new copy")
    args = parser.parse_args()
    if args.worker:
        require(os.environ.get(CONTROL) == args.worker and
                not args.output.resolve().is_relative_to(args.source.resolve()), "unsafe worker")
        trial(args)
    else:
        with benchmark_lock():
            series(args)
