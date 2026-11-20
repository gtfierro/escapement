"""Run one finite workload: python -m benchmarks.run --config ... --output ..."""
import argparse
from datetime import datetime, timezone
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

from escapement import CapacityError, Engine, build_info

from .config import load
from .dag import build, verify
from .load import Generator

try:
    import resource
except ImportError:  # Windows has no getrusage.
    resource = None
from .metrics import correlate, distribution, write_csv, write_json
from .progress import Progress


def submit(engine, request_id, mutations):
    """One ingest request. A seam for tests: native methods cannot be patched."""
    return engine.ingest("benchmark", request_id, mutations)


class Collector:
    def __init__(self, processor, interval):
        self.processor = processor
        self.interval_ns = int(interval * 1e9)
        self.next_sample_ns = 0
        self.reports = []
        self.samples = []
        self.progress = None

    def poll(self, *, force=False):
        self.reports.extend(self.processor.take_reports())
        now = self.processor.clock_ns()
        if force or now >= self.next_sample_ns:
            status = self.processor.status()
            # Isolated failures are a per-operator map; the backlog keeps a count.
            engine = dict(status["engine"])
            failures = engine.pop("failures", {})
            engine.pop("cached", None)
            active = engine.pop("active_epoch", None)
            engine["active_epoch"] = active["epoch"] if active else None
            engine["active_epoch_elapsed_ms"] = active["elapsed_ms"] if active else None
            self.samples.append({"clock_ns": now, **engine, "failed_operators": len(failures)})
            self.next_sample_ns = now + self.interval_ns
            if status["error"]:
                raise RuntimeError(status["error"])
            if self.progress is not None:
                self.progress(status, now, self.reports)
            return status
        return None

    def sleep_until(self, deadline_ns):
        # Poll during pacing rather than accumulating reports for the whole run.
        # Deadlines never shift when admission or generation falls behind.
        while True:
            self.poll()
            remaining = deadline_ns - self.processor.clock_ns()
            if remaining <= 0:
                return
            time.sleep(min(remaining / 1e9, self.interval_ns / 1e9))

    def drain(self, timeout):
        deadline = self.processor.clock_ns() + int(timeout * 1e9)
        while True:
            status = self.poll(force=True)
            target = status["engine"]["accepted"]
            last = status["last_report"]
            # Wait for diagnostic recording too: publication can precede the
            # driver's accounting by a few instructions.
            accounted = target == 0 or (last is not None and last["applied"] >= target)
            if status["engine"]["pending_requests"] == 0 and accounted:
                self.reports.extend(self.processor.take_reports())
                return status
            if self.processor.clock_ns() >= deadline:
                raise TimeoutError(f"drain exceeded {timeout}s; pending requests remain")
            time.sleep(self.interval_ns / 1e9)


def usage():
    """CPU seconds and peak memory of this process and its reaped children.
    On Windows only this process's CPU time is known; the others are None."""
    if resource is None:
        times = os.times()
        return {"parent_cpu_s": times.user + times.system, "children_cpu_s": None,
                "parent_peak_rss_bytes": None, "child_peak_rss_bytes": None}
    parent = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    rss_scale = 1 if sys.platform == "darwin" else 1024
    return {"parent_cpu_s": parent.ru_utime + parent.ru_stime,
            "children_cpu_s": children.ru_utime + children.ru_stime,
            "parent_peak_rss_bytes": parent.ru_maxrss * rss_scale,
            "child_peak_rss_bytes": children.ru_maxrss * rss_scale}


def revision():
    try:
        root = Path(__file__).resolve().parents[1]
        head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True, timeout=5).strip()
        dirty = subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True, timeout=5)
        return {"head": head, "dirty": bool(dirty)}
    except (OSError, subprocess.SubprocessError):
        return None


def source_digest():
    root = Path(__file__).resolve().parents[1]
    paths = set()
    for directory in ("src", "bindings", "python", "benchmarks"):
        for path in (root / directory).rglob("*"):
            if path.is_file() and path.suffix in {".rs", ".py", ".toml"}:
                paths.add(path)
    for name in ("Cargo.toml", "Cargo.lock", "pyproject.toml", "uv.lock"):
        paths.add(root / name)
    digest = hashlib.sha256()
    for path in sorted(paths):
        digest.update(str(path.relative_to(root)).encode() + b"\0")
        digest.update(path.read_bytes() + b"\0")
    return digest.hexdigest()


def run(config, output, *, keep_database=False, progress=False):
    config.validate()
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=False)
    write_json(output / "config.json", config.to_dict())
    write_json(output / "environment.json", {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "platform": platform.platform(), "python": sys.version,
        "logical_cpus": os.cpu_count(), "executable": sys.executable,
        "versions": {name: importlib.metadata.version(name)
                     for name in ("escapement-db", "polars", "pyarrow")},
        "native_build": build_info(), "git": revision(),
        "terminal_progress": progress,
        "source_sha256": source_digest(),
        "resource_scope": "engine + Python harness; child RSS is maximum child, not a sum",
    })
    temporary = tempfile.TemporaryDirectory(prefix="escapement-benchmark-")
    database = (output if keep_database else Path(temporary.name)) / "state.duckdb"
    engine = processor = None
    collector = None
    requests = []
    baseline = None
    last_status = None
    start_usage = None
    end_usage = None
    closed_usage = None
    origin = load_end = finish = None
    correct = False
    error = None
    setup = {}
    disk_bytes = 0
    try:
        started = time.perf_counter()
        plan, terminals = build(config)
        setup["plan_ms"] = (time.perf_counter() - started) * 1000
        write_json(output / "plan.json", plan.to_dict())
        engine = Engine(
            database, workers=config.workers, epoch_requests=config.epoch_requests,
            max_pending_requests=config.max_pending_requests,
        )
        processor = engine.start(interval=config.interval, report_capacity=config.report_capacity)
        collector = Collector(processor, config.sample_interval)
        started = time.perf_counter()
        deployment = engine.activate("deploy", plan)
        processor.read_after(deployment, timeout=config.drain_timeout)
        collector.drain(config.drain_timeout)
        setup["activation_ms"] = (time.perf_counter() - started) * 1000
        generator = Generator(config)
        for index in range(config.warmup_batches):
            mutations, rows = generator.batch(index)
            receipt = submit(engine, f"warmup-{index}", mutations)
            generator.accept(rows)
            processor.read_after(receipt, timeout=config.drain_timeout)
            collector.drain(config.drain_timeout)

        baseline = processor.status()["stats"]
        collector.reports.clear()
        collector.samples.clear()
        collector.next_sample_ns = 0
        start_usage = usage()
        origin = processor.clock_ns()
        if progress:
            collector.progress = Progress(requests, baseline, origin)
        for index in range(config.batches):
            scheduled = None
            if config.rate_hz:
                burst_index = index // config.burst_batches
                offset_s = burst_index * config.burst_batches / config.rate_hz
                scheduled = origin + int(offset_s * 1e9)
                collector.sleep_until(scheduled)
            else:
                collector.poll()
            # Generate after the schedule deadline: scheduling latency therefore
            # includes generation; admission latency starts at the ingest call.
            mutations, rows = generator.batch(config.warmup_batches + index)
            record = {"batch": index, "rows": len(rows), "scheduled_ns": scheduled,
                      "started_ns": processor.clock_ns(), "returned_ns": None,
                      "sequence": None, "rejected": False}
            requests.append(record)
            try:
                receipt = submit(engine, f"load-{index}", mutations)
                record["sequence"] = receipt.sequence
                generator.accept(rows)
            except CapacityError:
                # One attempt per offered batch. Report overload explicitly;
                # retrying here would silently reduce the offered load.
                record["rejected"] = True
            finally:
                record["returned_ns"] = processor.clock_ns()
            collector.poll()
        if config.rate_hz:
            nominal_s = config.batches / config.rate_hz
            collector.sleep_until(origin + int(nominal_s * 1e9))
        load_end = processor.clock_ns()
        if collector.progress is not None:
            collector.progress.phase = "drain"
        last_status = collector.drain(config.drain_timeout)
        finish = processor.clock_ns()
        end_usage = usage()  # Exclude the independent correctness scan below.
        if collector.progress is not None:
            collector.progress.phase = "drained"
            collector.progress(last_status, finish, collector.reports, force=True)
        verify(engine, config, generator.expected, terminals)
        correct = True
    except (Exception, KeyboardInterrupt) as failure:
        error = f"{type(failure).__name__}: {failure}"
    finally:
        if processor is not None:
            finish = finish or processor.clock_ns()
            load_end = load_end or finish
            end_usage = end_usage or usage()
            last_status = processor.status()
            if collector is not None:
                collector.reports.extend(processor.take_reports())
            try:
                # Work already executing must finish; there is no hard native
                # cancellation deadline. A failed run does not drain its queue.
                processor.stop(drain=error is None)
                engine.close()
                # A stopped processor still holds the engine and its Python
                # workers; release it so the workers exit and are counted.
                processor = None
                if collector is not None:
                    collector.processor = None
            except Exception as failure:
                error = error or f"shutdown: {failure}"
            closed_usage = usage()
            disk_bytes = sum(path.stat().st_size for path in database.parent.glob("state.duckdb*"))
        temporary.cleanup()

    reports = collector.reports if collector else []
    samples = collector.samples if collector else []
    stats = {}
    if baseline is not None and last_status is not None:
        stats = {name: value - baseline[name] for name, value in last_status["stats"].items()
                 if name not in ("peak_workers", "operators")}
        # Per-operator totals, less what each operator had done by the baseline.
        before = baseline["operators"]
        stats["operators"] = {
            operator: {key: value - before.get(operator, {}).get(key, 0) for key, value in totals.items()}
            for operator, totals in last_status["stats"]["operators"].items()
        }
        stats["peak_workers"] = max((item["report"]["peak_workers"] for item in reports), default=0)
    dropped = stats.get("reports_dropped", 0)
    correlate(requests, reports, reports_dropped=dropped)
    accepted = [row for row in requests if row["sequence"] is not None]
    completed = [row for row in accepted if row["completed_ns"] is not None]
    input_rows = sum(row["rows"] for row in accepted)
    load_s = (load_end - origin) / 1e9 if origin is not None else 0.0
    elapsed_s = (finish - origin) / 1e9 if origin is not None else 0.0
    valid = error is None and not dropped and len(completed) == len(accepted) and correct
    if dropped:
        error = error or f"{dropped} timing reports dropped; increase report_capacity"
    elif len(completed) != len(accepted):
        error = error or "publication timing missing for accepted requests"
    resources = end_usage or usage()
    if closed_usage:
        # Warm workers are reaped only at close, and RUSAGE_CHILDREN counts a
        # child only once reaped. This includes any worker CPU spent before
        # the load started, e.g. during warmup.
        resources["children_cpu_s"] = closed_usage["children_cpu_s"]
    if start_usage:
        for name in ("parent_cpu_s", "children_cpu_s"):
            if resources[name] is not None:
                resources[name] -= start_usage[name]
    summary = {
        "status": "ok" if valid else "failed", "error": error,
        "correctness_passed": correct,
        "timing_reports_complete": not dropped and len(completed) == len(accepted),
        "offered_batches": len(requests), "offered_rows": sum(row["rows"] for row in requests),
        "accepted_batches": len(accepted), "rejected_batches": sum(row["rejected"] for row in requests),
        "accepted_rows": input_rows, "completed_batches_with_timing": len(completed),
        "acceptance_fraction": len(accepted) / len(requests) if requests else None,
        "completion_fraction": len(completed) / len(accepted) if accepted else None,
        "configured_batches_per_s": config.rate_hz, "load_s": load_s,
        "drain_s": max(0.0, elapsed_s - load_s), "elapsed_s": elapsed_s,
        "accepted_rows_per_load_s": input_rows / load_s if load_s else None,
        "offered_batches_per_load_s": len(requests) / load_s if load_s else None,
        "published_mutations_per_elapsed_s": stats.get("source_mutations", 0) / elapsed_s if elapsed_s else None,
        "admission_ms": distribution([(row["returned_ns"] - row["started_ns"]) / 1e6
                                      for row in accepted]),
        "schedule_slip_ms": distribution([(row["started_ns"] - row["scheduled_ns"]) / 1e6
                                          for row in requests if row["scheduled_ns"] is not None]),
        "publication_ms": distribution([(row["completed_ns"] - row["started_ns"]) / 1e6
                                        for row in completed]),
        "scheduled_publication_ms": distribution([(row["completed_ns"] - row["scheduled_ns"]) / 1e6
                                                  for row in completed if row["scheduled_ns"] is not None]),
        "max_sampled_pending_requests": max((row["pending_requests"] for row in samples), default=0),
        "epoch_total_ms": distribution([item["report"]["timings"]["total_ms"] for item in reports]),
        "runtime": stats, "setup": setup, "resources": resources,
        "database_bytes_after_close": disk_bytes, "database_retained": keep_database,
        "final_engine": last_status["engine"] if last_status else None,
    }
    fields = ["batch", "rows", "scheduled_ns", "started_ns", "returned_ns", "sequence", "rejected", "completed_ns"]
    write_csv(output / "requests.csv", requests, fields)
    backlog = ["clock_ns", "epoch", "accepted", "applied", "pending_requests",
               "admission_commits", "admitted_requests", "failed_operators",
               "oldest_pending_ms", "active_epoch", "active_epoch_elapsed_ms"]
    write_csv(output / "backlog.csv", samples, backlog)
    with (output / "epochs.jsonl").open("w") as handle:
        for item in reports:
            handle.write(json.dumps(item, allow_nan=False) + "\n")
    write_json(output / "summary.json", summary)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=Path("benchmarks/workloads/fanout.toml"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--set", action="append", default=[], metavar="NAME=TOML_VALUE")
    parser.add_argument("--keep-database", action="store_true")
    parser.add_argument("--progress", action="store_true",
                        help="Print live throughput, latency, backlog and rejections about once a second.")
    args = parser.parse_args()
    config = load(args.config, args.set)
    output = args.output or Path("benchmarks/results") / datetime.now().strftime("%Y%m%d-%H%M%S-%f")
    if args.progress:
        pace = f"{config.rate_hz:g} batches/s" if config.rate_hz else "unpaced"
        print(f"Generating {config.batches} batches × {config.batch_size} rows; "
              f"{pace}; {config.shape}/{config.backend}; results: {output}", flush=True)
    result = run(config, output, keep_database=args.keep_database, progress=args.progress)
    print(f"{result['status']}: {output / 'summary.json'}")
    print(f"accepted={result['accepted_batches']} rejected={result['rejected_batches']} "
          f"publication p95={result['publication_ms']['p95']} ms")
    if result["error"]:
        print(result["error"], file=sys.stderr)
    return 0 if result["status"] == "ok" else 1


if __name__ == "__main__":
    raise SystemExit(main())
