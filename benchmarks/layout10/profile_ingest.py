"""Measure durable admission and publication independently of Python observers.

Run a bounded, deterministic load through the ordinary replay producer, or
read an existing instrumented trace. Each epoch's commit is charged once
for stage totals and shared by all the requests that epoch published for
latency. Admission, publication and maintenance can overlap.
"""

import argparse
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from itertools import chain, islice
import json
from pathlib import Path

import pyarrow as pa

from evidence import (Evidence, Requests, asset_inventory, benchmark_lock, check_status,
                      check_wheel, distribution, file_hash, sampled)
from inputs import (ANCHOR, BATCH, DATABASE, DAY, Digests, archive_bounds, archive_reader,
                    archive_windows, live, require, snapshot_digest, source_names)
from progress import trace
from replay import flush, ingest, maintenance_trials, scheduled, verify_sources


def timings(events):
    """Join native commits to verified source epochs and scheduled deadlines.

    Missing observers, missing commits and overflows invalidate a trace.
    Keep the clock bracket visible so a delayed sample cannot silently
    masquerade as a precise deadline measurement.
    """
    offers, observations, commits = {}, {}, {}
    stages = defaultdict(list)
    maintenance = defaultdict(list)
    clock = None
    imported = None
    reopened = False
    for event in events:
        kind = event["event"]
        if kind == "profile_clock":
            require(clock is None, "multiple profile clocks")
            clock = event
        elif kind == "profile":
            require(event["dropped"] == 0, "profile overflow")
            for stage, key, first, last in event["samples"]:
                require(first <= last, "native clock moved backwards")
                stages[stage].append((last - first) / 1e6)
                if stage == "commit":
                    require(key not in commits, "duplicate source commit")
                    commits[key] = last
        elif kind == "offered":
            key = event["phase"], event["request"]
            require(key not in offers, "duplicate offer")
            offers[key] = event["due_ns"]
        elif kind == "observed" and "source_ms" in event:
            key = event["phase"], event["request"]
            require(key not in observations, "duplicate source observation")
            observations[key] = event
        elif kind == "import":
            imported = event
        elif kind in ("flush", "flush_partial", "pruned") and "start_ns" in event:
            # Only count intervals where a cursor actually advanced. This
            # shows temporal overlap, not which thread advanced the cursor.
            advanced = (event["actual"] > event["previous"] if kind == "pruned" else
                        event["after"]["settled"] > event["before"]["settled"])
            if advanced:
                maintenance[event["phase"]].append((event["start_ns"], event["end_ns"]))
        elif kind == "reopened":
            reopened = True
        elif kind in ("failure", "aborted"):
            raise ValueError(f"failed replay: {event}")
    require(reopened, "missing reopen verification")
    require(clock is not None and commits, "missing profile clock or commits")
    require(offers and offers.keys() == observations.keys(), "incomplete source observations")
    phases = defaultdict(lambda: defaultdict(list))
    overlaps = defaultdict(int)
    tolerance = clock["uncertainty_ns"] / 1e6
    for key, due in offers.items():
        observation = observations[key]
        epoch = observation["epoch"]
        require(epoch in commits, f"missing source commit at {epoch}")
        committed = commits[epoch] + clock["offset_ns"]
        latency = (committed - due) / 1e6
        if key[0] in maintenance:
            overlaps[key[0]] += any(start < committed and due < end
                                    for start, end in maintenance[key[0]])
        observer = observation["source_ms"] - latency
        require(min(latency, observer) >= -tolerance, "commit outside observation interval")
        phases[key[0]]["commit_ms"].append(latency)
        phases[key[0]]["observer_ms"].append(observer)
    result = {
        "clock_uncertainty_ns": clock["uncertainty_ns"],
        "phases": {phase: {k: distribution(v) for k, v in values.items()}
                   for phase, values in phases.items()},
        "stages_ms": {stage: dict(total=sum(values), **distribution(values))
                      for stage, values in stages.items()},
    }
    # These comparisons are descriptive. An overlap audit and sufficient
    # independent repetitions are still required before applying the gate.
    ratios = {}
    for phase, metrics in result["phases"].items():
        label, _, number = phase.partition("-")
        if label in ("settle", "prune") and number.isdigit():
            idle = result["phases"].get("idle-" + number)
            require(idle and idle["commit_ms"]["p50"] > 0, "missing paired idle control")
            ratios[phase] = metrics["commit_ms"]["p99"] / idle["commit_ms"]["p50"]
    if ratios:
        result["commit_p99_over_idle_p50"] = ratios
    if overlaps:
        result["overlapping_requests"] = dict(overlaps)
    if imported:
        first = min(t for (phase, _), t in offers.items() if phase == "bulk")
        last = max(commits[e["epoch"]] + clock["offset_ns"]
                   for (phase, _), e in observations.items() if phase == "bulk")
        # A short import can end before the live stream. Only use arrivals
        # scheduled while publication was outstanding for this comparison.
        mixed = [(commits[observations[key]["epoch"]] + clock["offset_ns"] - deadline) / 1e6
                 for key, deadline in offers.items()
                 if key[0] == "mixed" and first <= deadline < last]
        if mixed:
            result["mixed_during_bulk_ms"] = distribution(mixed)
        seconds = (imported["t_ns"] - first) / 1e9
        require(seconds > 0, "invalid import duration")
        result.update(bulk_s=seconds, bulk_rows_per_s=imported["rows"] / seconds)
    return result


def fixture(batches):
    """Generate 100 streams of 1,000 numeric points per 100k-row write."""
    count = BATCH // 100
    names = pa.array([f"archive/measurement/{s:04}" for s in range(100) for _ in range(count)])
    values = pa.array(range(BATCH), pa.float64())
    text = pa.nulls(BATCH, pa.string())
    start = ANCHOR - 168 * DAY
    for index in range(batches):
        low = start + index * count
        times = pa.array(list(range(low, low + count)) * 100, pa.int64())
        yield pa.record_batch(dict(stream=names, time=times, number=values, text=text))


def prepare_prefix(path, batches):
    """Cache a sorted source-only prefix once, outside the timed loader.

    Keep the original first shard boundaries even for a prefix. It is safe
    to release that range only in a new disposable benchmark store.
    """
    with benchmark_lock(), archive_reader(DATABASE, path.parent) as db:
        bounds = archive_bounds(db)[:2]
        low, high, source = next(archive_windows(db, source_names(db), bounds))
        first = next(source)
        schema = first.schema.with_metadata({"low": str(low), "high": str(high)})
        # Closing an IPC writer after an exception can leave a readable
        # prefix. Remove that incomplete file and never overwrite a fixture.
        with path.open("xb") as dest:
            try:
                with pa.ipc.new_file(dest, schema) as writer:
                    for i, batch in enumerate(islice(chain([first], source), batches), 1):
                        require(0 < batch.num_rows <= BATCH, "invalid archive batch")
                        writer.write_batch(batch)
                    require(i == batches, "first shard too small")
            except BaseException:
                path.unlink()
                raise


def prefix(path, batches):
    """Preserve the archive's actual batch boundaries, including short batches."""
    reader = pa.ipc.open_file(str(path))
    require(0 < batches <= reader.num_record_batches, "insufficient cached batches")
    metadata = reader.schema.metadata
    return (int(metadata[b"low"]), int(metadata[b"high"]),
            (reader.get_batch(i) for i in range(batches)))


def check_live(snapshot, count):
    """Recompute the mixed writes independently of the archive after restart."""
    expected = Digests()
    for i in range(count):
        expected.add(live(1213, i))
    actual = snapshot_digest(snapshot, list(expected.counts), ANCHOR, ANCHOR + count)
    require(actual == expected.finish(), "live payload changed across restart")


def run(args):
    """Run a fresh hybrid store and verify the entire input again on reopen."""
    from escapement import Engine

    settings = dict(memory_limit="4GB", workers=2, build_workers=2,
                    max_request_rows=BATCH, max_request_bytes=64 << 20)
    provenance = check_wheel(Engine, args.wheel, settings)
    with benchmark_lock(), closing(Evidence(args.output)) as out:
        store = out.root / "store"
        out.log("environment", settings=settings, batches=args.batches, live=args.live,
                window=args.window, rounds=args.rounds, maintenance=args.maintenance,
                sliding_window=args.sliding_window,
                archive_sha256=file_hash(args.archive_prefix) if args.archive_prefix else None,
                **provenance, **asset_inventory(out.root))
        try:
            with Engine.open(store, **settings) as engine, sampled(engine, out):
                require(hasattr(engine._inner, "_drain_profile"), "build with replay-profile")
                if args.archive_prefix:
                    low, high, batches = prefix(args.archive_prefix, args.batches)
                else:
                    low = ANCHOR - 168 * DAY
                    high = low + DAY
                    batches = fixture(args.batches)
                engine.begin_import("source", low, high)
                # Pay first-use Arrow initialization before scheduling arrivals.
                windows = [(low, high, chain([next(batches)], batches))]
                with Requests(engine, out, 120) as bulk, Requests(engine, out, 120) as stream, \
                        ThreadPoolExecutor(1) as pool:
                    task = pool.submit(ingest, bulk, windows, False, "progressive", high,
                                       args.sliding_window, args.window)
                    task.add_done_callback(out.worker_done)
                    if args.live:
                        scheduled(stream, "mixed", 1213, 0, args.live, 10)
                    expected = task.result()
                    engine.advance_import("source", high)
                    flush(engine, out, "import")
                    if args.maintenance:
                        maintenance_trials(stream, 1213, range(args.rounds), args.maintenance)
                        flush(engine, out, "reclaim")
                status = engine.status()
                require(status["accepted"] == status["applied"] == len(out.sequences),
                        "receipt count mismatch")
            with Engine.open(store, **settings) as engine:
                verify_sources(engine.snapshot(), expected, out)
                if args.live:
                    check_live(engine.snapshot(), args.live)
                status = engine.status()
                check_status(status)
                require(not status["change_log"], "unsettled on reopen")
                out.log("reopened", status=status)
        except BaseException as error:
            out.log("aborted", error=repr(error))
            raise


def main():
    """Write a new profile or analyze an existing replay without opening its store."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--prepare-prefix", type=Path, help="create a fresh archive IPC file and exit")
    parser.add_argument("--archive-prefix", type=Path, help="use a prepared archive IPC file")
    parser.add_argument("--analyze", action="store_true")
    parser.add_argument("--sliding-window", action="store_true")
    parser.add_argument("--window", type=int, default=16, help="maximum outstanding bulk receipts")
    parser.add_argument("--batches", type=int, default=64)
    parser.add_argument("--live", type=int, default=100, help="20-key writes at 10 Hz")
    parser.add_argument("--maintenance", type=int, default=0, help="writes per extra trial")
    parser.add_argument("--rounds", type=int, default=1)
    args = parser.parse_args()
    if args.prepare_prefix:
        require(args.batches > 0 and not (args.analyze or args.archive_prefix or args.output),
                "use --prepare-prefix with --batches alone")
        prepare_prefix(args.prepare_prefix, args.batches)
        return
    require(args.output, "specify --output")
    if not args.analyze:
        require(args.wheel and 0 < args.batches <= DAY // (BATCH // 100)
                and args.window > 0 and 0 <= args.live < 100_000
                and 0 <= args.maintenance <= 2000 and args.rounds > 0, "invalid profile options")
        run(args)
    print(json.dumps(timings(trace(args.output / "events.jsonl")), indent=2))


if __name__ == "__main__":
    main()
