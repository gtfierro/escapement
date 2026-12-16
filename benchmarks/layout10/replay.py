"""Run one isolated replay with a candidate wheel and a fresh store.

The small and full profiles share the same public engine path. The full
profile adds a read-only source scan and the two archived plans. Every
trial leaves its traces and store under a unique output directory.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import re
from threading import Event
from time import monotonic_ns, sleep

from evidence import (Evidence, Requests, asset_inventory, benchmark_lock, check_full_run,
                      check_status, check_wheel, file_hash, footprint, sampled, summarize)
from inputs import (ANCHOR, ARCHIVE_ROWS, BASELINE, BATCH, DATABASE, DAY, PLANS, Digests,
                    archive_bounds, archive_reader, archive_windows, live, require, rows, snapshot_digest,
                    source_names, synthetic)


def options(args):
    """Match production settings except for intentionally scaled smoke limits."""
    full = args.profile == "full"
    budget = args.settlement_rows
    if budget is None:
        budget = 1_000_000 if full else 500
    require(0 < budget < 1 << 63, "settlement rows must fit a positive BIGINT")
    values = dict(
        partition_interval=args.width_days * 86400, stream_groups=args.groups,
        seal_after=None if args.policy == "native" else args.seal_days * 86400,
        retention=30 * 86400, change_log_rows=1_000_000 if full else 500,
        settlement_rows=budget,
        workers=2, build_workers=8 if full else 2,
        memory_limit="32GB" if full else "1GB",
    )
    if full:
        # A replace includes a range delete followed by 100k point writes.
        values.update(max_request_rows=BATCH + 1, max_request_bytes=64 << 20)
    return values


def check_payload(snapshot, batch):
    """Confirm a scheduled write at its own epoch, including both value masks."""
    expected = Digests()
    expected.add(batch)
    low = batch.column("time")[0].as_py()
    result = snapshot_digest(snapshot, list(expected.counts), low, low + 1)
    require(result == expected.finish(), "live payload mismatch")


def scheduled(requests, phase, seed, offset, count, hz):
    """Offer exactly count writes on fixed deadlines, including overdue arrivals."""
    start = monotonic_ns()
    for i in range(count):
        due = start + i * 1_000_000_000 // hz
        batch = live(seed, offset + i)
        key = f"{phase}-{i}"
        sleep(max(0, due - monotonic_ns()) / 1e9)
        requests.submit(
            key, phase, lambda: requests.engine.write("live", key, batch), 20, due=due,
            verify=lambda snap, payload=batch: check_payload(snap, payload), built=True,
        )
    submitted = monotonic_ns()
    requests.drain()
    finished = monotonic_ns()
    requests.evidence.log("drain", phase=phase, requested_hz=hz, n=count,
                          completed_hz=1e9 * count / max(1, finished - start),
                          catch_up_ms=(finished - submitted) / 1e6)


# The wheel exposes the cut only in Refused's message. Match the exact
# diagnostic from upkeep::cycle so other refusals remain fatal.
BLOCKED_CUT = re.compile(
    r"refused: flush reached (\d+), eligible (\d+), published (\d+): evaluator work is outstanding"
)


def flush(engine, out, phase, idle=True):
    """Require a full drain at idle. Live maintenance may drain a safe prefix."""
    from escapement import Refused

    before = engine.status()
    start = monotonic_ns()
    cut = {}
    try:
        engine.flush()
    except Refused as error:
        # Concurrent arrivals can race even a pre-call check of eligibility.
        # The evaluator can also catch up before status() returns. Use the
        # engine's fixed cut and retry on the next maintenance tick only.
        match = BLOCKED_CUT.fullmatch(str(error))
        if idle or match is None:
            raise
        reached, eligible, published = map(int, match.groups())
        if not (reached <= eligible <= published and reached < published):
            raise
        cut = dict(reached=reached, eligible=eligible, published=published)
    end = monotonic_ns()
    status = engine.status()
    out.log("flush_partial" if cut else "flush", phase=phase, ms=(end - start) / 1e6,
            start_ns=start - out.origin, end_ns=end - out.origin,
            before=before, after=status, **cut, **footprint(out.root))
    check_status(status)
    if cut:
        require(status["settled"] >= cut["reached"], "flush did not settle its reported cut")
    if idle:
        require(status["change_log"] == 0, f"{phase} left log rows")


def ingest(requests, windows, full, mode, end, sliding=False, window=16):
    """Admit bounded batches, saving the independent source digest per time shard."""
    require(window > 0, "empty receipt window")
    total = large = writes = 0
    expected = []
    for low, high, batches in windows:
        digest = Digests()
        for batch in batches:
            require(0 < batch.num_rows <= BATCH, "oversized bulk request")
            digest.add(batch)
            key = f"bulk-{writes}"
            requests.submit(key, "bulk", lambda: requests.engine.write("archive", key, batch),
                            batch.num_rows)
            writes += 1
            total += batch.num_rows
            if batch.num_rows == BATCH:
                large += batch.num_rows
            # Both policies bound outstanding receipts. The sliding
            # producer can replace the oldest as soon as its observers finish.
            if sliding:
                requests.drain(keep=window - 1)
            elif writes % window == 0:
                requests.drain()
        # Keep the observation barrier identical across policies. A shard
        # can end inside a span. The store releases only complete spans.
        requests.drain()
        summary = digest.finish()
        expected.append((low, high, summary))
        requests.evidence.log("expected", kind="source", low=low, high=high, streams=summary)
        # Keep the final span protected until the input checks succeed.
        if mode == "progressive" and high < end:
            requests.engine.advance_import("source", high)
            requests.evidence.log("advance_import", through=high)
    require(expected and expected[-1][1] == end, "incomplete archive range")
    if full:
        require(total == ARCHIVE_ROWS, f"source row count changed to {total}")
        require(large >= 1_000_000_000, "fewer than 1B source rows in 100k requests")
    requests.evidence.log("import", rows=total, full_batches_rows=large, writes=writes)
    return expected


def verify_sources(snapshot, expected, out):
    """Compare sorted current values by name, independent of IDs and physical layout."""
    for low, high, want in expected:
        if not want:
            continue
        start = monotonic_ns()
        actual = snapshot_digest(snapshot, list(want), low, high)
        out.log("read", name="source-shard", low=low, high=high,
                rows=sum(value[0] for value in actual.values()), ms=(monotonic_ns() - start) / 1e6)
        require(want == actual, f"source digest mismatch in [{low}, {high})")


def read_trials(snapshot, out, names):
    """Time identical first and warm probes, retaining comparable result digests."""
    if names:
        cases = [(case, low, high, [names[key] for key in ids])
                 for case, low, high, ids, _ in json.loads((BASELINE / "suite.json").read_text())
                 if ids and all(key in names for key in ids) and case != "latest300"]
    else:
        cases = [
            ("window", ANCHOR - 1, ANCHOR + DAY, ["fixture/dense"]),
            ("cross", ANCHOR - 169 * DAY, ANCHOR + DAY, ["fixture/dense", "fixture/sparse"]),
        ]
    require(cases, "no applicable read controls")
    for case, low, high, streams in cases:
        previous = None
        for sample in range(3):
            start = monotonic_ns()
            result = snapshot_digest(snapshot, streams, low, high)
            out.log("read", name=case, sample=sample, low=low, high=high,
                    ms=(monotonic_ns() - start) / 1e6, streams=result)
            require(previous is None or previous == result, f"unstable answer for {case}")
            previous = result


def replacements(requests, full):
    """Force separate epochs for control writes and check each exact net key count."""
    engine = requests.engine
    stream = "replay/edit"
    start = ANCHOR - 168 * DAY

    def mutation(key, batch, deletes, count):
        """Observe the source note only when there is no concurrent writer."""
        receipt = requests.submit(
            key, "edit", lambda: engine.write("edit", key, batch, deletes=deletes),
            0 if batch is None else batch.num_rows,
        )
        requests.drain()
        epoch = engine.epochs_of([receipt])[0]
        note = engine.epochs(after=epoch - 1, limit=1)[0]
        require(note["epoch"] == epoch and note["report"]["keys"] == count, f"bad count for {key}")
        requests.evidence.log("net", key=key, epoch=epoch, net=count)
        return epoch

    def points(offset, size, base):
        """Use compact numeric values with a known independent readback."""
        return rows([stream] * size, range(start + offset, start + offset + size),
                    range(base, base + size))

    offset = 0
    for size in ([20, 300, 10_000] if full else [20, 300]):
        mutation(f"new-{size}", points(offset, size, 0), None, size)
        batch = points(offset, size, 1)
        mutation(f"changed-{size}", batch, None, size)
        mutation(f"same-{size}", batch, None, 0)
        offset += size
    start += offset
    size = BATCH if full else 256
    chunks = 25 if full else 2
    for i in range(chunks):
        mutation(f"initial-{i}", points(i * size, size, 0), None, size)
    previous = mutation("replace", points(0, size, 0), [(stream, start, start + size)], 0)
    flush(engine, requests.evidence, "before-corrections")
    expected = Digests()
    for i in range(chunks):
        batch = points(i * size, size, 1)
        expected.add(batch)
        mutation(f"correction-{i}", batch, None, size)
    end = start + size * chunks
    require(snapshot_digest(engine.snapshot(), [stream], start, end) == expected.finish(),
            "correction mismatch")
    mutation("delete", None, [(stream, start, end)], size * chunks)
    flush(engine, requests.evidence, "after-deletion")
    require(not snapshot_digest(engine.snapshot(), [stream], start, end), "deleted keys resurrected")
    original = Digests()
    for i in range(chunks):
        original.add(points(i * size, size, 0))
    require(snapshot_digest(engine.snapshot(previous), [stream], start, end) == original.finish(),
            "history changed during rewrite")


def derived_plan(root):
    """Create two independent output streams with a deterministic, retriable fault."""
    marker = root / "allow-calculation"
    code = f'''from pathlib import Path


def copy(frame, context):
    """Copy each point once the replay allows recovery."""
    if not Path({str(marker)!r}).exists():
        raise RuntimeError("expected replay failure")
    return {{"value": frame.select("time", "value", "text")}}
'''.encode()
    mod = ("replay_function", sha256(code).hexdigest(), "replay_function.py", False, code)
    template = {
        "id": "copy", "annotations": None,
        "definition": {
            "function": {"module": mod[0], "digest": mod[1], "name": "copy", "mode": "per_window"},
            "window": {"anchors": {"instant": {}}, "body": "point"},
            "roles": {"x": {"reach": {"span": {"before": 0, "after": 0}},
                            "reads": "bound", "driving": True}},
            "ports": ["value"],
        },
    }
    plan = {"templates": [template], "instances": [], "bindings": []}
    for key in ("00", "01"):
        plan["instances"].append({"template": "copy", "key": key, "parameters": {},
                                  "annotations": None, "outputs": {"value": f"replay/output/{key}"}})
        plan["bindings"].append({"template": "copy", "instance": key, "role": "x",
                                 "stream": f"replay/live/{key}", "valid_from": None,
                                 "valid_to": None, "context": ""})
    return marker, mod, plan


def retry_fixture(requests):
    """Check failure, retry and output equality through the public evaluator."""
    engine = requests.engine
    marker, module, plan = derived_plan(requests.evidence.root)
    receipt = requests.submit("failure", "retry", lambda: engine.activate("failure", plan, modules=[module]))
    snap = requests.built_snapshot(receipt)
    outputs = [inst["outputs"]["value"] for inst in plan["instances"]]
    failed = snap.describe(outputs)
    require(len(failed) == 2 and all((entry["behind"] or {}).get("reason") == "failed"
                                     for entry in failed), "failed outputs missing")
    marker.touch(exist_ok=False)
    receipt = requests.submit("resume", "retry", lambda: engine.retry("resume"))
    snap = requests.built_snapshot(receipt)
    for output in outputs:
        source = output.replace("output", "live")
        expected = snapshot_digest(snap, [source])
        require(snapshot_digest(snap, [output]) == {output: expected[source]}, "retry failed")
    requests.drain()


def compare_derived(out, args, name, actual):
    """Check every available scalar result, leaving missing comparisons explicit."""
    if args.expected_derived:
        path = args.expected_derived / f"{name}.json"
        reference = json.loads(path.read_text())
    elif args.reference_events:
        from progress import trace

        # The scalar replay can time out between plans. A completed first
        # digest is still an independent check of the hourly calculation.
        path = args.reference_events
        reference = next((event["streams"] for event in trace(path)
                          if event["event"] == "derived" and event["name"] == name), None)
        if reference is None:
            out.log("open", reason=f"no completed {name} derived digest in {path}")
            return
    else:
        out.log("open", reason=f"no independent {name} derived digest supplied")
        return
    require(reference == actual, f"{name} output mismatch")
    out.log("verified_derived", name=name, reference=str(path), streams=len(actual))


def rebuild(requests, args, modules, prepared):
    """Activate archived plans in order and hash the rebuilt outputs separately."""
    for i, name in enumerate(("active", "candidate")):
        if prepared is None:
            path = PLANS / f"{name}.json"
            plan, digest = json.loads(path.read_text()), file_hash(path)
        else:
            plan, modules, digest = prepared.pop(name)
        out = requests.evidence
        outputs = sorted(output for inst in plan["instances"] for output in inst["outputs"].values())
        out.log("plan", name=name, sha256=digest, instances=len(plan["instances"]))
        if i:
            count = sum(inst["template"] == "interpolated-outliers" for inst in plan["instances"])
            require(count == 30_079, "unexpected cleaner count")
        receipt = requests.submit(name, "activation",
                                  lambda: requests.engine.activate(name, plan, modules=modules))
        scheduled(requests, f"{name}-live", args.seed, (i + 5) * 1_000_000, 1000, 10)
        snapshot = requests.built_snapshot(receipt)
        descriptions = snapshot.describe(outputs)
        require(len(descriptions) == len(outputs) and all(not item["behind"] for item in descriptions),
                f"{name} plan has missing or failed outputs")
        actual = snapshot_digest(snapshot, outputs)
        out.log("derived", name=name, streams=actual)
        compare_derived(out, args, name, actual)
        del snapshot
        flush(requests.engine, out, name)


def mixed_import(engine, out, args, windows, start, end):
    """Use independent receipt queues for live and bulk traffic in a shared store."""
    full = args.profile == "full"
    if args.import_mode != "automatic":
        engine.begin_import("source", start, end)
    with Requests(engine, out, args.timeout) as bulk, \
            Requests(engine, out, args.timeout) as stream, \
            ThreadPoolExecutor(1) as pool:
        task = pool.submit(ingest, bulk, windows, full, args.import_mode, end,
                           args.sliding_window, args.window)
        task.add_done_callback(out.worker_done)
        try:
            if not args.bulk_only:
                scheduled(stream, "mixed", args.seed, 0, 1000 if full else 5, 10)
            expected = task.result()
        except BaseException as error:
            # The producer pool joins before the request contexts unwind.
            # Wake a bulk thread waiting on receipts before that join.
            out.abort(error)
            raise
    if args.import_mode != "automatic":
        engine.advance_import("source", end)
        out.log("advance_import", through=end)
    require(engine.pending_import("source") is None, "incomplete import")
    flush(engine, out, "import")
    if args.bulk_only:
        # Keep later phases identical, including the source names used by the
        # evaluator retry case. Log the import boundary before admitting live rows.
        with Requests(engine, out, args.timeout) as stream:
            scheduled(stream, "after-bulk", args.seed, 0, 1000 if full else 5, 10)
    status = engine.status()
    if args.policy == "hybrid":
        require(status["sealed_files"] > 0 and footprint(out.root)["parquet_files"] > 0,
                "hybrid run did not create any segments")
    else:
        require(status["sealed_files"] == 0 and footprint(out.root)["parquet_files"] == 0,
                "native policy created segments")
    return expected


def maintenance(engine, out, phase, prune, stop):
    """Repeat explicit work until the live trial ends, logging each observed interval."""
    while not stop.is_set():
        if prune:
            before = engine.status()
            floor = before["evaluated"]
            start = monotonic_ns()
            actual = engine.prune(floor)
            end = monotonic_ns()
            out.log("pruned", phase=phase, requested=floor, actual=actual,
                    previous=before["retention"], ms=(end - start) / 1e6,
                    start_ns=start - out.origin, end_ns=end - out.origin, **footprint(out.root))
        else:
            flush(engine, out, phase, idle=False)
        stop.wait(1)


def maintenance_trials(requests, seed, rounds, count, *, rotate=False, skip_settle=False,
                       idle_count=None):
    """Pair each idle control with live settlement and pruning at 10 Hz.

    A fresh range of round numbers lets a repeat on a closed store copy
    use distinct receipt keys and event times. Reusing an earlier round
    could measure deduplication instead of new writes. Rotate conditions
    by position for steady trials while keeping input time increasing.
    Retirement controls omit the explicit settlement phase but keep
    the exact idle and prune payloads from the three-phase replay. A
    shorter idle sample is for exploratory checkpoint trials only.
    """
    engine, out = requests.engine, requests.evidence
    labels = ("idle", "settle", "prune")
    for index, i in enumerate(rounds):
        offset = 100_000 * (i + 1)
        start = index % len(labels) if rotate else 0
        for position, label in enumerate(labels[start:] + labels[:start]):
            if label == "settle" and skip_settle:
                continue
            shift = position * 2000
            phase = f"{label}-{i}"
            if label == "idle":
                scheduled(requests, phase, seed, offset + shift,
                          count if idle_count is None else idle_count, 10)
                continue
            stop = Event()
            with ThreadPoolExecutor(1) as pool:
                work = pool.submit(maintenance, engine, out, phase, label == "prune", stop)
                work.add_done_callback(out.worker_done)
                try:
                    scheduled(requests, phase, seed, offset + shift, count, 10)
                finally:
                    stop.set()
                work.result()


def stream_trials(engine, out, args):
    """Keep arrivals running while maintenance works. Capture actual overlap."""
    full = args.profile == "full"
    with Requests(engine, out, args.timeout) as requests:
        scheduled(requests, "steady-1", args.seed, 10_000, 1000 if full else 2, 1)
        scheduled(requests, "steady-10", args.seed, 20_000, 6000 if full else 10, 10)
        maintenance_trials(requests, args.seed, range(3 if full else 1), 1000 if full else 5)
    flush(engine, out, "reclaim")


def build_history(requests, args, modules, prepared, start, end):
    """Optionally keep the overlapping history native across both activations."""
    engine, out = requests.engine, requests.evidence
    if args.defer_derived:
        engine.begin_import("derived", start, end)
        out.log("derived_import", start=start, end=end, status=engine.status())
    rebuild(requests, args, modules, prepared)
    # A failed build or digest check leaves the import registered on disk.
    if args.defer_derived:
        require(engine.pending_import("derived") == (start, end), "lost derived import")
        engine.advance_import("derived", end)
        require(engine.pending_import("derived") is None, "derived import still open")
        flush(engine, out, "derived-seal")


def exercise(engine, out, args, prepared):
    """Keep the SQL extractor independent of the candidate and close it after ingest."""
    full = args.profile == "full"
    names = None
    if full:
        with archive_reader(DATABASE, out.root / "spill") as db:
            names = source_names(db)
            modules = None if prepared is not None else db.execute(
                "SELECT module, digest, file, package, bytes FROM legacy.modules"
            ).fetchall()
            bounds = archive_bounds(db, args.width_days if args.align_shards else None)
            windows = archive_windows(db, names, bounds)
            expected = mixed_import(engine, out, args, windows, bounds[0], bounds[-1])
    else:
        windows = list(synthetic(args.seed))
        expected = mixed_import(engine, out, args, windows, windows[0][0], windows[-1][1])
    verify_sources(engine.snapshot(), expected, out)
    read_trials(engine.snapshot(), out, names)
    with Requests(engine, out, args.timeout) as requests:
        replacements(requests, full)
        retry_fixture(requests)
        flush(engine, out, "derived")
        if full:
            build_history(requests, args, modules, prepared, bounds[0], bounds[-1])
        else:
            scheduled(requests, "derived-live", args.seed, 1000, 5, 10)
            requests.submit("retire", "retire", lambda: engine.activate(
                "retire", {"templates": [], "instances": [], "bindings": []}), built=True)
            requests.drain()
    stream_trials(engine, out, args)
    return expected


def prepare_plans(args, info):
    """Use the archived runtime by default. Only an explicit opt-in runs scripts."""
    info["defer_derived"] = args.defer_derived
    if args.batched_transforms:
        from batched import prepare

        plans, info["transforms"] = prepare(args.batched_transforms)
        return plans
    return None


def run(args):
    """Validate candidate provenance and host limits before making a fresh store."""
    from escapement import Engine

    settings = options(args)
    info = asset_inventory(args.output.parent)
    if args.profile == "full":
        check_full_run(info, args.workspace_gb)
    provenance = check_wheel(Engine, args.wheel, settings)
    with benchmark_lock(), closing(Evidence(args.output)) as out:
        prepared = prepare_plans(args, info)
        store = out.root / "store"
        out.log("environment", settings=settings, seed=args.seed, profile=args.profile,
                policy=args.policy, bulk_only=args.bulk_only, import_mode=args.import_mode,
                align_shards=args.align_shards, sliding_window=args.sliding_window,
                window=args.window, **info, **provenance)
        try:
            with Engine.open(store, **settings) as engine, sampled(engine, out):
                expected = exercise(engine, out, args, prepared)
                status = engine.status()
                require(status["accepted"] == status["applied"] == len(out.sequences),
                        "accepted, applied and observed request counts disagree")
                out.log("final", status=status, receipts=len(out.sequences))
            with Engine.open(store, **settings) as reopened:
                verify_sources(reopened.snapshot(), expected, out)
                check_status(reopened.status())
                out.log("reopened", status=reopened.status(), **footprint(out.root))
        except BaseException as error:
            out.log("aborted", error=repr(error))
            raise
        finally:
            summary = summarize(out.root / "events.jsonl")
            (out.root / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")


def main():
    """Check inputs without opening a store or run one candidate workload."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--bulk-only", action="store_true",
                        help="finish initial import and flush before starting live traffic")
    parser.add_argument("--sliding-window", action="store_true",
                        help="replace completed bulk receipts one at a time")
    parser.add_argument("--window", type=int,
                        help="maximum outstanding bulk receipts (4 with live traffic, 16 for --bulk-only)")
    parser.add_argument("--output", type=Path, help="new, absent directory below an existing root")
    parser.add_argument("--wheel", type=Path, help="exact release wheel already installed")
    parser.add_argument("--profile", choices=["small", "full"], default="small")
    parser.add_argument("--policy", choices=["hybrid", "native"], default="hybrid")
    parser.add_argument("--import-mode", choices=["automatic", "deferred", "progressive"],
                        default="automatic", help="first-seal policy during archive admission")
    parser.add_argument("--align-shards", action="store_true",
                        help="align regular full-archive input shards to the persisted span grid")
    parser.add_argument("--width-days", type=int, choices=[28, 56], default=56)
    parser.add_argument("--groups", type=int, default=8)
    parser.add_argument("--seal-days", type=int, default=56)
    parser.add_argument("--settlement-rows", type=int,
                        help="target rows per cut, keeping the profile's wake threshold fixed")
    parser.add_argument("--seed", type=int, default=1213)
    parser.add_argument("--workspace-gb", type=int, help="measured disk headroom needed for full replay")
    reference = parser.add_mutually_exclusive_group()
    reference.add_argument("--expected-derived", type=Path, help="independent active and candidate JSON digests")
    reference.add_argument("--reference-events", type=Path,
                           help="compare each completed derived digest in a previous scalar trace")
    parser.add_argument("--batched-transforms", type=Path,
                        help="compile trusted local scripts in this directory, including during preflight")
    parser.add_argument("--defer-derived", action="store_true",
                        help="defer first seals of archive history through both plan builds")
    parser.add_argument("--timeout", type=float,
                        help="seconds per receipt observation, including time queued after admission")
    args = parser.parse_args()
    if args.window is None:
        # Fewer queued batches shorten the wait behind an import publication.
        # An isolated loader can instead optimize for source throughput.
        args.window = 16 if args.bulk_only else 4
    if args.window < 1:
        parser.error("--window must be positive")
    if (args.batched_transforms or args.defer_derived) and args.profile != "full":
        parser.error("batched transforms and derived import require the full profile")
    if args.align_shards and args.profile != "full":
        parser.error("--align-shards requires the full profile")
    if args.preflight:
        info = asset_inventory(args.output.parent if args.output else Path.cwd())
        info["options"] = options(args)
        prepare_plans(args, info)
        if args.wheel:
            from escapement import Engine
            info.update(check_wheel(Engine, args.wheel, options(args)))
        print(json.dumps(info, indent=2))
        return
    if not args.output or not args.wheel:
        parser.error("candidate runs require --output and --wheel")
    if args.timeout is None:
        args.timeout = 6 * 3600 if args.profile == "full" else 60
    require(args.timeout > 0 and args.groups > 0 and args.seal_days >= 0, "invalid replay settings")
    run(args)


if __name__ == "__main__":
    main()
