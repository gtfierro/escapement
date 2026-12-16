"""Run a single-factor retirement comparison on fresh, private store copies.

The parent holds the benchmark lock throughout the series. Each worker
copies its input under the store lock and exits deliberately after a
durable drain, leaving DuckDB's WAL for the parent to recover. No trial
opens the original in Escapement. Preserve failed stores for inspection.
"""

from argparse import ArgumentParser
from contextlib import closing, contextmanager, nullcontext
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from threading import Event, Thread
from time import monotonic_ns, sleep

from evidence import (Evidence, Requests, asset_inventory, benchmark_lock, check_status,
                      check_wheel, file_hash, footprint, sampled)
from inputs import Digests, live, require, snapshot_digest
from profile_maintenance import copy_store, reference
from progress import report, trace
from pruning import diagnose
from replay import flush, maintenance_trials, scheduled, verify_sources
from wal import watch_wal

POLICIES = {"baseline": (16, 100_000), "checkpoint64": (64, 100_000), "delete50k": (16, 50_000)}
REBUILDS = {"rebuild-held": (16, None), "baseline": POLICIES["baseline"],
            "baseline-held": POLICIES["baseline"], "rebuild": (16, None)}
READERS = dict.fromkeys(("lease", "resume", "none"), POLICIES["baseline"])
# A control wheel from before resumable scans must still prove its physical pin.
READER_TRIALS = READERS | {"scan": POLICIES["baseline"]}
ALL_POLICIES = POLICIES | REBUILDS | READER_TRIALS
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
    """Sample native storage and RSS between the slower directory scans."""
    import psutil

    process = psutil.Process()
    catalog = store / "catalog.duckdb"
    stop = Event()

    def sample():
        """Emit only new peaks to limit trace traffic in the timed worker."""
        peak = -1
        rss_peak = allocated_peak = 0
        try:
            while not stop.is_set():
                size = wal_bytes(store)
                rss = process.memory_info().rss
                allocated = catalog.stat().st_blocks * 512 + size
                if rss > rss_peak or allocated > allocated_peak:
                    rss_peak = max(rss_peak, rss)
                    allocated_peak = max(allocated_peak, allocated)
                    out.log("workspace", rss=rss, native=allocated)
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


def native(store, select_reader=False):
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
            result = dict(kept=kept, retired=retired, names=names)
            if select_reader:
                result["reader"] = reader_selection(db, spans)
            return result


def reader_selection(db, spans):
    """Select enough unchanged native rows to fill the bounded Arrow queue.

    The small smoke fixture only has source streams. On the archive choose
    live derived names in the first affected span and extend the read over
    both spans. Names stay local to the worker.
    """
    if not spans:
        names = db.execute("""SELECT name FROM streams WHERE name LIKE 'archive/measurement/%'
                            ORDER BY name LIMIT 16""").fetchall()
        return [None, None, [name for name, in names]]
    table = spans[0][2]  # Validated by native() before interpolating.
    groups = db.execute(f"""SELECT s.name, count(*) AS n FROM {table} t JOIN streams s
        ON s.id=t.stream WHERE s.until IS NULL GROUP BY s.name ORDER BY n DESC, s.name
        LIMIT 1024""").fetchall()
    names, rows = [], 0
    for name, count in groups:
        names.append(name)
        rows += count
        if rows >= 1_000_000:
            break
    require(rows >= 500_000, "insufficient native fixture for a blocked reader")
    return [spans[0][0], spans[-1][1], names]


@contextmanager
def reader_control(engine, selection, out, smoke, mode):
    """Warm the same selection, then keep nothing, a lease or a paused scan.

    The first page starts the DuckDB snapshot. The worker can enqueue only
    two more pages before waiting for the consumer. A logical epoch lease
    by itself would not demonstrate that the old file generation was held.
    """
    import pyarrow as pa

    low, high, names = selection
    snapshot = engine.snapshot()
    expected = snapshot_digest(snapshot, names, low, high)
    total = sum(row[0] for row in expected.values())
    epoch = snapshot.epoch
    if mode not in ("scan", "resume"):
        # Drop every reference in the empty control. The lease case keeps
        # the public snapshot but no query or DuckDB transaction.
        if mode == "none":
            del snapshot
        out.log("control", mode=mode, epoch=epoch, rows=total)
        yield
        flush(engine, out, "held")
        out.log("control_end", status=engine.status(), **footprint(out.root / "store"))
        if mode == "none":
            snapshot = engine.snapshot()
        require(snapshot_digest(snapshot, names, low, high) == expected,
                "reader selection changed across retirement")
        del snapshot
        out.log("released", rows=total)
        return
    actual = Digests()
    stream = snapshot.read(names, start=low, end=high)
    with pa.RecordBatchReader.from_stream(stream) as reader:
        first = reader.read_next_batch()
        actual.add(first)
        require(total > 6 * first.num_rows, "reader fits in buffered pages")
        out.log("pinned", rows=total, names=len(names), first=first.num_rows, epoch=epoch, mode=mode)
        if mode == "resume":
            # Give the producer time to fill the two-page queue and reach
            # its timeout. The file inventory below verifies actual release.
            sleep(0.5)
        yield
        flush(engine, out, "held")
        held = engine.status()
        if mode == "resume":
            require(not held["retired_files"], "paused stream kept the old generation")
        elif not smoke:
            require(held["retired_files"] >= 178, "reader did not retain the old generation")
        out.log("held", status=held, **footprint(out.root / "store"))
        for batch in reader:
            actual.add(batch)
        require(actual.finish() == expected, "old reader changed across retirement")
    del snapshot, stream
    out.log("released", rows=total)


def reader_windows(engine, out, selection, args, seed, rounds, count, window):
    """Bracket release with identical 10 Hz loads, each starting after a flush.

    The initial idle and pruning phases reproduce the retirement experiment.
    Stop explicit prune calls for both extra windows so their frequency and
    progress cannot explain any remaining difference. Keep automatic work on.
    """
    store = out.root / "store"
    with watch_wal(store, out), wal_peak(store, out), Requests(engine, out, 300) as requests:
        with reader_control(engine, selection, out, args.smoke, args.worker):
            out.log("before_writes", **footprint(store))
            maintenance_trials(requests, seed, rounds, count, skip_settle=True)
            flush(engine, out, "cleanup")
            out.log("before_release", status=engine.status(), wal=wal_bytes(store))
            scheduled(requests, "before-3", seed, 406_000, window, 10)
        flush(engine, out, "reclaim")
        out.log("after_release", status=engine.status(), wal=wal_bytes(store))
        scheduled(requests, "after-3", seed, 408_000, window, 10)
    flush(engine, out, "final")


def trial(args):
    """Exit without closing only after checking that all live writes drained."""
    from escapement import Engine

    source = args.source / "events.jsonl"
    env, _, rounds = reference(trace(source), args.smoke, "initial")
    settings = env["settings"]
    wheel = check_wheel(Engine, args.wheel, settings)
    seed = env.get("seed", 1213)
    count = 5 if args.smoke else 1000
    readers = args.worker in READER_TRIALS
    window = (5 if args.smoke else 500) if readers else 0
    with closing(Evidence(args.output)) as out:
        store = out.root / "store"
        out.log("environment", origin=out.origin, original_trace=file_hash(source),
                settings=settings, seed=seed, count=count, policy=args.worker, window=window,
                **wheel, **asset_inventory(args.output))
        copy_store(args.source / "store", store)
        held = args.worker.endswith("-held")
        before = native(store, select_reader=held or readers)
        selection = before.pop("reader", None)
        out.log("copied", before=before)
        engine = Engine.open(store, **settings)
        samples, dropped = engine._inner._drain_profile()
        check = [key for name, key, _, _ in samples if name == "catalog_open"]
        require(not dropped and check == [ALL_POLICIES[args.worker][0]], "wrong replay wheel or policy")
        initial = engine.status()["accepted"]
        with sampled(engine, out):
            flush(engine, out, "recovery-start")
            out.log("initial_space", **footprint(store))
            if readers:
                reader_windows(engine, out, selection, args, seed, rounds, count, window)
            else:
                pin = reader_control(engine, selection, out, args.smoke, "resume") if held else nullcontext()
                with pin:
                    out.log("before_writes", **footprint(store))
                    with watch_wal(store, out), wal_peak(store, out), Requests(engine, out, 300) as requests:
                        maintenance_trials(requests, seed, rounds, count, skip_settle=True)
                flush(engine, out, "reclaim")
            out.log("after_space", **footprint(store))
        status = engine.status()
        check_status(status)
        writes = 2 * (count + window)
        require(status["accepted"] == status["applied"] == initial + writes
                and len(out.sequences) == writes and min(out.sequences) > initial
                and status["settled"] == status["published"] and not status["retired_files"],
                "incomplete trial")
        out.log("drained", status=status, wal=wal_bytes(store))
    # Keep the engine alive through process exit. A graceful close can
    # checkpoint on detach and remove the recovery work under test.
    os._exit(EXIT)


def verify_live(snapshot, seed, count, window=0, *, idle_count=None):
    """Recompute all new rows after restart, outside the measured recovery time."""
    idle = count if idle_count is None else idle_count
    for offset, size in ((400_000, idle), (404_000, count), (406_000, window), (408_000, window)):
        if not size:
            continue
        expected = Digests()
        for i in range(size):
            expected.add(live(seed, offset + i))
        low = live(seed, offset).column("time")[0].as_py()
        actual = snapshot_digest(snapshot, list(expected.counts), low, low + size)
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
            verify_live(snapshot, env["seed"], env["count"], env["window"],
                        idle_count=env.get("idle_count"))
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
    sizes = dict.fromkeys(("idle-3", "prune-3"), env["count"])
    if env["window"]:
        sizes.update(dict.fromkeys(("before-3", "after-3"), env["window"]))
    require(stats["phases"].keys() == sizes.keys() and all(
        p["offered"] == sizes[name] and not any(p[k] for k in
            ("missing_source", "missing_built", "missing_cursor", "missing_confirmed"))
        for name, p in stats["phases"].items()), "incomplete observations")
    limit = ALL_POLICIES[env["policy"]][1]
    native_steps = (len(before["retired"]) if limit is None else
                    sum((n + limit - 1) // limit for n in before["retired"]))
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


def worker_policy(name):
    """Use the same FIFO delete policy in all three reader conditions."""
    return "baseline" if name in READER_TRIALS else name.removesuffix("-held")


def series(args):
    """Rotate policies. Delete only successful private copies while locked."""
    require(CONTROL not in os.environ, "set the policy only inside the disposable worker")
    _, expected, _ = reference(trace(args.source / "events.jsonl"), args.smoke, "initial")
    require(not args.output.resolve().is_relative_to(args.source.resolve()), "nested output")
    args.output.mkdir()
    names = list(READERS if args.readers else REBUILDS if args.rebuild else POLICIES)
    if args.reader:
        # Run one full trace under a process profiler. Keep all restart and
        # inventory checks, but do not present it as a repeated comparison.
        names = [args.reader]
    for repeat in range(1 if args.smoke or args.reader else 3):
        for name in names[repeat:] + names[:repeat]:
            root = args.output / f"{repeat + 1}-{name}"
            print("starting", root, flush=True)
            command = ["uv", "run", "--no-cache", "--offline", "--no-project", "--python",
                       sys.executable, "python", "-B", __file__, "--worker", name, "--source",
                       str(args.source), "--wheel", str(args.wheel), "--output", str(root)]
            if args.smoke:
                command.append("--smoke")
            result = subprocess.run(command, env={**os.environ, CONTROL: worker_policy(name)})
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
    matrix = parser.add_mutually_exclusive_group()
    matrix.add_argument("--reader", choices=READER_TRIALS, help="profile one reader trial with recovery")
    matrix.add_argument("--readers", action="store_true",
                        help="compare no reader, an epoch lease and a paused Arrow scan")
    matrix.add_argument("--rebuild", action="store_true",
                        help="compare FIFO deletes and rebuilds with and without a held reader")
    parser.add_argument("--worker", choices=ALL_POLICIES, help="internal worker for a new copy")
    args = parser.parse_args()
    if args.worker:
        require(os.environ.get(CONTROL) == worker_policy(args.worker) and
                not args.output.resolve().is_relative_to(args.source.resolve()), "unsafe worker")
        trial(args)
    else:
        with benchmark_lock():
            series(args)
