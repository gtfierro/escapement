"""Compare steady live ingestion, a background refit, and model publication."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import json
import math
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tempfile
import time

from escapement import Cached, Engine, FixedBucket, Input, Mutation, Operator, Plan, Pointwise
from escapement import PythonFunction, build_info

from .config import Config
from .dag import build, verify
from .load import BASE_NS, Generator, TICK_NS
from .metrics import correlate, distribution, write_csv, write_json
from .run import Collector, revision, source_digest

CASES = ("baseline", "compute", "publish")
TRAIN, MODEL, FEATURES, SCORES = (f"urn:bench:mixed:{name}" for name in
                                ("train", "model", "features", "scores"))
DAY_NS = 86_400 * TICK_NS
TRAIN_STEP_NS = 1_000_000
TRAIN_CORRECTION = 1024
TRIGGER_NS = 2_050_000_000
SAMPLE_S = 0.02
LIVE = Config(streams=1_000, width=1_000, batch_size=100, rate_hz=10,
              warmup_batches=10, sample_interval=SAMPLE_S,
              epoch_requests=128, max_pending_requests=10_000)


def plan(passes):
    foreground, terminals = build(LIVE)
    artifact = Path(__file__).with_name("transforms.py")
    trainer = Operator(
        "trainer", [Input(TRAIN, "value")], {"out": MODEL}, FixedBucket(DAY_NS, BASE_NS),
        PythonFunction.from_file(artifact, "fit_constant"),
        parameters={"passes": passes}, cached=Cached(every_ms=1),
    )
    scorer = Operator(
        "scorer", [Input(FEATURES, "feature"), Input(MODEL, "model")], {"out": SCORES},
        Pointwise(), PythonFunction.from_file(artifact, "score_windows", batch=True),
        as_of={"model": 2 * DAY_NS},
    )
    return Plan("mixed-load", [*foreground.operators, trainer, scorer]), terminals


def train_value(index):
    return 10 + index % 7


def feature_value(index):
    return 20 + index % 23


def seed_database(database, args):
    declaration, _ = plan(args.passes)
    with Engine(database, workers=args.workers) as engine:
        for stream, count, start, stride, value in (
            (TRAIN, args.training_rows, BASE_NS, TRAIN_STEP_NS, train_value),
            (FEATURES, args.score_rows, BASE_NS + TICK_NS, TICK_NS, feature_value),
        ):
            for first in range(0, count, 5_000):
                rows = [Mutation.put(stream, start + i * stride, value(i))
                        for i in range(first, min(first + 5_000, count))]
                engine.ingest("setup", f"{stream}-{first}", rows)
                engine.step()
        engine.activate("setup", declaration)
        engine.step()
        receipt = engine.refresh_once()
        if receipt is None or engine.step()["applied"] != receipt.sequence:
            raise AssertionError("failed to publish the seed model")
        check_scores(engine.snapshot(), args, "baseline")
        engine.seal()


def rss_bytes(pid=None):
    """Sum resident pages for the Linux process tree at this sample."""
    root = os.getpid() if pid is None else pid
    seen = set()
    pending = [root]
    resident = 0
    while pending:
        process = pending.pop()
        if process in seen:
            continue
        seen.add(process)
        directory = Path("/proc") / str(process)
        try:
            resident += int((directory / "statm").read_text().split()[1])
            for task in (directory / "task").iterdir():
                try:
                    pending.extend(int(child) for child in (task / "children").read_text().split())
                except (FileNotFoundError, ProcessLookupError):
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue
    return resident * os.sysconf("SC_PAGE_SIZE")


def check_scores(snapshot, args, case):
    total = sum(train_value(i) for i in range(args.training_rows))
    if case == "publish":
        total += TRAIN_CORRECTION
    estimate = (1 - (7 / 8) ** args.passes) * total / args.training_rows
    model, = snapshot.query(MODEL, limit=2)
    if model.event_time_ns != BASE_NS or not math.isclose(model.value, estimate):
        raise AssertionError(f"model value {model.value} differs from {estimate}")
    scores = snapshot.query(SCORES, limit=args.score_rows + 1)
    if len(scores) != args.score_rows:
        raise AssertionError(f"expected {args.score_rows} scores, got {len(scores)}")
    for i, row in enumerate(scores):
        if (row.event_time_ns != BASE_NS + (i + 1) * TICK_NS
                or not math.isclose(row.value, feature_value(i) + estimate)):
            raise AssertionError(f"incorrect score at index {i}")


def offer(engine, processor, request_id, mutations, scheduled_ns):
    started = processor.clock_ns()
    receipt = engine.ingest("mixed-load", request_id, mutations)
    returned = processor.clock_ns()
    return {"scheduled_ns": scheduled_ns, "started_ns": started, "returned_ns": returned,
            "sequence": receipt.sequence}


def produce(engine, processor, origin, seconds, generator):
    requests = []
    for index in range(int(seconds * LIVE.rate_hz)):
        deadline = origin + round(index * 1e9 / LIVE.rate_hz)
        remaining = deadline - processor.clock_ns()
        if remaining > 0:
            time.sleep(remaining / 1e9)
        mutations, rows = generator.batch(LIVE.warmup_batches + index)
        requests.append(offer(engine, processor, f"live-{index}", mutations, deadline))
        generator.accept(rows)
    return requests


def overlaps(rows, start, end):
    return [row for row in rows if row["started_ns"] < end and row["completed_ns"] >= start]


def latencies(requests):
    return {
        "write_to_publication_ms": distribution(
            (r["completed_ns"] - r["started_ns"]) / 1e6 for r in requests
        ),
        "receipt_to_publication_ms": distribution(
            max(0, r["completed_ns"] - r["returned_ns"]) / 1e6 for r in requests
        ),
        "scheduled_to_publication_ms": distribution(
            (r["completed_ns"] - r["scheduled_ns"]) / 1e6 for r in requests
        ),
        "schedule_slip_ms": distribution(
            max(0, r["started_ns"] - r["scheduled_ns"]) / 1e6 for r in requests
        ),
    }


def scorer_worker_timings(before, after):
    phases = {phase: after[phase]["total_ms"] - before[phase]["total_ms"]
              for phase in ("prepare", "queue_wait", "cold_start", "execution", "worker_roundtrip", "function")}
    jobs = after["returned_jobs"] - before["returned_jobs"]
    if jobs <= 0 or after["function"]["count"] - before["function"]["count"] != jobs:
        raise AssertionError("missing Python scorer timings")
    if not 0 <= phases["function"] <= phases["worker_roundtrip"] <= phases["execution"]:
        raise AssertionError(f"inconsistent Python scorer timings: {phases}")
    return {
        "jobs": jobs,
        "native_request_preparation_ms": phases["prepare"],
        "queue_wait_ms": phases["queue_wait"],
        "worker_startup_ms": phases["cold_start"],
        "python_function_ms": phases["function"],
        "worker_io_and_validation_ms": phases["worker_roundtrip"] - phases["function"],
        "native_response_decoding_ms": phases["execution"] - phases["worker_roundtrip"],
    }


def measure(engine, processor, args):
    collector = Collector(processor, SAMPLE_S)
    generator = Generator(LIVE)
    for index in range(LIVE.warmup_batches):
        mutations, rows = generator.batch(index)
        receipt = engine.ingest("warmup", str(index), mutations)
        generator.accept(rows)
        processor.read_after(receipt, timeout=LIVE.drain_timeout)
    if args.warm_scorer:
        for i, value in enumerate((feature_value(0) + 1, feature_value(0))):
            receipt = engine.ingest("warm-scorer", str(i), [
                Mutation.put(FEATURES, BASE_NS + TICK_NS, value),
            ])
            processor.read_after(receipt, timeout=LIVE.drain_timeout)
    warm = collector.drain(LIVE.drain_timeout)
    workers_before = engine.python_worker_stats()["telemetry"] if args.profile_scorer else None
    initial = warm["engine"]["cached"]["trainer"]["published"]
    collector.reports.clear()
    collector.samples.clear()
    collector.next_sample_ns = 0
    origin = processor.clock_ns()
    trigger = None
    memory = []
    with ThreadPoolExecutor(max_workers=1) as pool:
        live = pool.submit(produce, engine, processor, origin, args.seconds, generator)
        while True:
            now = processor.clock_ns()
            if args.case != "baseline" and trigger is None and now >= origin + TRIGGER_NS:
                value = train_value(0) + (TRAIN_CORRECTION if args.case == "publish" else 0)
                trigger = offer(engine, processor, "refit", [Mutation.put(TRAIN, BASE_NS, value, quality=1)],
                                origin + TRIGGER_NS)
            memory.append({"clock_ns": now, "rss_bytes": rss_bytes()})
            status = collector.poll(force=True)
            if status["refresh_error"]:
                raise RuntimeError(status["refresh_error"])
            if live.done():
                requests = live.result()
                published = status["engine"]["cached"]["trainer"]["published"]
                refreshed = published["epoch"] > initial["epoch"]
                target = max(requests[-1]["sequence"], status["engine"]["accepted"])
                reported = status["last_report"]["applied"] >= target
                timed = status["refresh_timing"] and status["refresh_timing"]["sequence"] is not None
                if (reported and status["engine"]["pending_requests"] == 0
                        and (args.case == "baseline" or (refreshed and timed))):
                    break
            if now - origin > (args.seconds + LIVE.drain_timeout) * 1e9:
                raise TimeoutError(f"workload did not drain: {status}")
            time.sleep(SAMPLE_S)
    collector.reports.extend(processor.take_reports())
    dropped = status["stats"]["reports_dropped"] - warm["stats"]["reports_dropped"]
    correlate([*requests, *([trigger] if trigger else [])], collector.reports, reports_dropped=dropped)
    if dropped or any(row["completed_ns"] is None for row in requests):
        raise AssertionError("missing epoch reports for live receipts")
    if status["engine"]["failures"]:
        raise AssertionError(status["engine"]["failures"])
    if args.case == "baseline" and (refreshed or status["refresh_timing"]):
        raise AssertionError("unexpected refresh in the baseline")
    snapshot = engine.snapshot()
    check_scores(snapshot, args, args.case)
    _, terminals = plan(args.passes)
    verify(engine, LIVE, generator.expected, terminals)
    summary = {
        "origin_ns": origin, "seconds": args.seconds, "offered_rows_per_s": LIVE.batch_size * LIVE.rate_hz,
        "live_writes": latencies(requests), "peak_sampled_rss_bytes": max(row["rss_bytes"] for row in memory),
        "max_sampled_oldest_pending_ms": max((row["oldest_pending_ms"] or 0 for row in collector.samples)),
        "refresh": None, "correct": True,
    }
    if trigger:
        timing = status["refresh_timing"]
        epoch, = [e for e in collector.reports if e["report"]["epoch"] == published["epoch"]]
        report = epoch["report"]
        completed = epoch["completed_ns"]
        start = completed - round(report["timings"]["total_ms"] * 1e6)
        expected = args.score_rows if args.case == "publish" else 0
        scorer, = [op for op in report["executions"] if op["operator"] == "scorer"]
        if (scorer["groups"] != expected or report["applied"] < timing["sequence"]
                or timing["run"]["input_epoch"] != published["input_epoch"]
                or trigger["completed_ns"] is None
                or start >= origin + args.seconds * 1e9):
            raise AssertionError(f"unexpected refresh publication: {timing}, {scorer}")
        compute = [timing["started_ns"], timing["ready_ns"]]
        publish = [start, completed]
        summary["refresh"] = {
            "timing": timing, "input_change": trigger, "epoch": report["epoch"],
            "trigger_publication_to_start_ms": max(0, compute[0] - trigger["completed_ns"]) / 1e6,
            "compute_and_stage_ms": (compute[1] - compute[0]) / 1e6,
            "ready_to_admission_ms": (timing["admitted_ns"] - compute[1]) / 1e6,
            "admission_to_epoch_start_ms": max(0, start - timing["admitted_ns"]) / 1e6,
            "publication_epoch_ms": report["timings"]["total_ms"],
            "publication_commit_ms": report["timings"]["publish_ms"],
            "synchronous_scorer_ms": report["operator_ms"].get("scorer", 0),
            "synchronous_score_windows": expected,
            "compute_interval_ns": compute, "publication_interval_ns": publish,
            "live_overlap_compute": latencies(overlaps(requests, *compute)),
            "live_overlap_publication": latencies(overlaps(requests, *publish)),
        }
        if args.profile_scorer:
            phases = report["operator_timings"]["scorer"]
            if sum(phases.values()) > report["operator_ms"]["scorer"]:
                raise AssertionError(f"scorer phases overlap: {phases}")
            summary["refresh"]["scorer_phases_ms"] = phases
            after = engine.python_worker_stats()["telemetry"]
            worker = scorer_worker_timings(workers_before, after)
            starts = after["cold_start"]["count"] - workers_before["cold_start"]["count"]
            if starts != int(not args.warm_scorer):
                raise AssertionError(f"unexpected scorer cold starts: {starts}")
            summary["refresh"]["scorer_worker"] = worker
    write_csv(args.output / "requests.csv", requests, list(requests[0]))
    write_csv(args.output / "memory.csv", memory, list(memory[0]))
    write_csv(args.output / "backlog.csv", collector.samples, list(collector.samples[0]))
    with (args.output / "epochs.jsonl").open("w") as file:
        for entry in collector.reports:
            file.write(json.dumps(entry, allow_nan=False) + "\n")
    write_json(args.output / "summary.json", summary)


def run_case(args):
    args.output.mkdir(parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(prefix="escapement-mixed-run-") as directory:
        database = Path(directory) / args.seed_db.name
        shutil.copy2(args.seed_db, database)
        shutil.copytree(f"{args.seed_db}.blocks", f"{database}.blocks")
        with Engine(database, workers=args.workers, epoch_requests=LIVE.epoch_requests,
                    max_pending_requests=LIVE.max_pending_requests,
                    profile_operator="scorer" if args.profile_scorer else None) as engine:
            capacity = max(LIVE.report_capacity, int(args.seconds * LIVE.rate_hz) + 100)
            processor = engine.start(interval=LIVE.interval, report_capacity=capacity)
            try:
                measure(engine, processor, args)
            finally:
                processor.stop(drain=False)


def summarize(output, repetitions, cases):
    aggregate = {}
    for case in cases:
        live, compute, publish, baseline_compute, baseline_publish, runs = [], [], [], [], [], []
        for repetition in range(repetitions):
            directory = output / f"{repetition + 1}-{case}"
            run = json.loads((directory / "summary.json").read_text())
            with (directory / "requests.csv").open() as file:
                requests = [{key: int(value) for key, value in row.items()} for row in csv.DictReader(file)]
            runs.append(run)
            live.extend(requests)
            if refresh := run["refresh"]:
                compute.extend(overlaps(requests, *refresh["compute_interval_ns"]))
                publish.extend(overlaps(requests, *refresh["publication_interval_ns"]))
                if "baseline" in cases:
                    baseline = output / f"{repetition + 1}-baseline"
                    baseline_origin = json.loads((baseline / "summary.json").read_text())["origin_ns"]
                    with (baseline / "requests.csv").open() as file:
                        baseline_rows = [{key: int(value) for key, value in row.items()} for row in csv.DictReader(file)]
                    shift = baseline_origin - run["origin_ns"]
                    for key, matched in (("compute_interval_ns", baseline_compute),
                                         ("publication_interval_ns", baseline_publish)):
                        start, end = refresh[key]
                        matched.extend(overlaps(baseline_rows, start + shift, end + shift))
        aggregate[case] = {"live_writes": latencies(live), "runs": runs}
        if case != "baseline":
            aggregate[case].update(
                live_overlap_compute=latencies(compute),
                live_overlap_publication=latencies(publish),
            )
            if "baseline" in cases:
                aggregate[case].update(
                    baseline_matched_compute=latencies(baseline_compute),
                    baseline_matched_publication=latencies(baseline_publish),
                )
    write_json(output / "summary.json", aggregate)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seconds", type=int, default=18)
    parser.add_argument("--training-rows", type=int, default=200_000)
    parser.add_argument("--score-rows", type=int, default=40_000)
    parser.add_argument("--passes", type=int, default=160)
    parser.add_argument("--repetitions", type=int, default=3)
    parser.add_argument("--workers", type=int, default=LIVE.workers)
    parser.add_argument("--profile-scorer", action="store_true",
                        help="run the publication case and record scorer timings")
    parser.add_argument("--warm-scorer", action="store_true",
                        help="prime the foreground Python scorer before measurement")
    parser.add_argument("--case", choices=CASES, help=argparse.SUPPRESS)
    parser.add_argument("--seed-db", type=Path, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if (sys.platform != "linux" or args.seconds * 1e9 <= TRIGGER_NS
            or not 1 <= args.training_rows <= 1_000_000 or not 1 <= args.score_rows <= 100_000
            or min(args.repetitions, args.passes, args.workers) <= 0):
        parser.error("use Linux, more than 2.05 seconds, and positive counts within the engine limits")
    if build_info()["debug_assertions"]:
        parser.error("the mixed-load benchmark requires a release build")
    os.environ["POLARS_MAX_THREADS"] = "1"
    if args.case:
        run_case(args)
        return
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    batches = int(args.seconds * LIVE.rate_hz)
    write_json(args.output / "config.json", {
        "seconds": args.seconds, "training_rows": args.training_rows, "score_rows": args.score_rows,
        "passes": args.passes, "repetitions": args.repetitions,
        "live": {**LIVE.to_dict(), "batches": batches, "workers": args.workers,
                 "report_capacity": max(LIVE.report_capacity, batches + 100)},
        "profile_scorer": args.profile_scorer, "warm_scorer": args.warm_scorer,
        "native_build": build_info(), "platform": platform.platform(), "git": revision(),
        "source_sha256": source_digest(), "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "polars_max_threads": 1,
    })
    cases = ("publish",) if args.profile_scorer else CASES
    with tempfile.TemporaryDirectory(prefix="escapement-mixed-seed-") as directory:
        database = Path(directory) / "seed.duckdb"
        print("Seeding shared history", flush=True)
        seed_database(database, args)
        for repeat in range(args.repetitions):
            # Rotate order to spread host drift over the three cases.
            offset = repeat % len(cases)
            for case in cases[offset:] + cases[:offset]:
                print(f"Run {repeat + 1}/{args.repetitions} {case}", flush=True)
                subprocess.run([
                    sys.executable, "-m", "benchmarks.mixed_load", "--case", case,
                    "--seed-db", str(database), "--output", str(args.output / f"{repeat + 1}-{case}"),
                    "--seconds", str(args.seconds), "--training-rows", str(args.training_rows),
                    "--score-rows", str(args.score_rows), "--passes", str(args.passes),
                    "--workers", str(args.workers),
                    *(["--warm-scorer"] if args.warm_scorer else []),
                    *(["--profile-scorer"] if args.profile_scorer else []),
                ], check=True)
    summarize(args.output, args.repetitions, cases)


if __name__ == "__main__":
    main()
