"""Foreground Linux/DuckDB storage soak with bounded telemetry."""
import argparse
from collections import deque
import csv
from datetime import timedelta
import hashlib
import importlib.metadata
import os
from pathlib import Path
import platform
import signal
import sys
import time

from escapement import Engine, Mutation, _native, build_info

from .config import Config
from .dag import build, source_stream
from .load import TICK_NS
from .metrics import write_json
from .run import revision, source_digest


STREAMS = 1_000
BATCH_SIZE = 100
BATCHES_PER_SECOND = STREAMS // BATCH_SIZE
BASE_NS = 1_800_057_600 * TICK_NS  # UTC midnight, so the run covers one event-time day.
MIB = 1024 * 1024
TIMEOUT_S = 120


class Latencies:
    """One bucket per millisecond, plus overflow. Size is independent of duration."""

    def __init__(self):
        self.buckets = [0] * 5_001
        self.count = 0
        self.max_ns = 0

    def add(self, duration_ns):
        if duration_ns < 0:
            raise ValueError("publication report predates the ingest call")
        self.buckets[min(duration_ns // 1_000_000, 5_000)] += 1
        self.count += 1
        self.max_ns = max(self.max_ns, duration_ns)

    def p99_bucket(self):
        rank = (99 * self.count + 99) // 100
        if rank:
            for index, count in enumerate(self.buckets):
                rank -= count
                if rank <= 0:
                    return index
        return None

    def summary(self):
        bucket = self.p99_bucket()
        return {
            "count": self.count,
            "p99_ms_bucket": bucket,
            "p99_bucket_width_ms": 1,
            "p99_overflow": bucket == 5_000,
            "p99_under_500_ms": None if bucket is None else bucket < 500,
            "max_ms": self.max_ns / 1e6 if self.count else None,
        }


def read_threads(workers):
    """Pin the foreground Rust and background seal thread identities after startup."""
    groups = {"foreground": [], "sealer": []}
    for task in Path("/proc/self/task").iterdir():
        try:
            name = (task / "comm").read_text().strip()
        except FileNotFoundError:
            continue
        if name in {"escapement-proc", "escapement-exec"}:
            groups["foreground"].append(task / "io")
        elif name == "escapement-seal":
            groups["sealer"].append(task / "io")
    if len(groups["foreground"]) != workers + 1 or len(groups["sealer"]) != 1:
        raise RuntimeError("could not identify all foreground and seal threads in /proc")
    return groups


def read_counters(groups):
    totals = {}
    for group, paths in groups.items():
        counts = {"syscr": 0, "read_bytes": 0}
        for path in paths:
            fields = dict(line.split(": ", 1) for line in path.read_text().splitlines())
            for key in counts:
                counts[key] += int(fields[key])
        totals[f"{group}_read_syscalls"] = counts["syscr"]
        totals[f"{group}_physical_read_bytes"] = counts["read_bytes"]
    return totals


class Monitor:
    def __init__(self, processor, log, workers, progress_seconds):
        self.processor = processor
        self.pending = deque()
        self.publication = Latencies()
        self.scheduled_publication = Latencies()
        self.max_schedule_slip_ns = 0
        self.groups = read_threads(workers)
        self.initial_io = read_counters(self.groups)
        self.origin_ns = processor.clock_ns()
        self.next_sample_ns = self.origin_ns
        self.progress_ns = progress_seconds * TICK_NS
        self.last = None
        self.peak_rss_bytes = 0
        self.log = log
        self.writer = None

    def poll(self):
        for entry in self.processor.take_reports():
            applied = entry["report"]["applied"]
            completed = entry["completed_ns"]
            while self.pending and self.pending[0][0] <= applied:
                _, started, scheduled = self.pending.popleft()
                self.publication.add(completed - started)
                self.scheduled_publication.add(completed - scheduled)
        now = self.processor.clock_ns()
        if self.pending and now - self.pending[0][1] >= TIMEOUT_S * TICK_NS:
            raise TimeoutError("a live write has waited two minutes for a publication report")
        return now

    def sample(self, now, phase="load"):
        status = self.processor.status()
        error = status["error"] or status["seal_error"] or status["engine"]["failures"]
        if error:
            raise RuntimeError(f"engine or seal failure: {error}")
        if status["stats"]["reports_dropped"]:
            raise RuntimeError("publication reports dropped; measured latencies are incomplete")
        rss = int(Path("/proc/self/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
        self.peak_rss_bytes = max(rss, self.peak_rss_bytes)
        io = {key: value - self.initial_io[key] for key, value in read_counters(self.groups).items()}
        elapsed = (now - self.origin_ns) / TICK_NS
        published = self.publication.count * BATCH_SIZE
        rate = ((published - self.last["published_rows"]) / (elapsed - self.last["elapsed_s"])
                if self.last and elapsed > self.last["elapsed_s"] else 0.0)
        p99 = self.publication.p99_bucket()
        row = {
            "phase": phase,
            "elapsed_s": elapsed,
            "accepted_rows": (self.publication.count + len(self.pending)) * BATCH_SIZE,
            "published_rows": published,
            "published_rows_per_s": round(rate, 3),
            "pending_requests": status["engine"]["pending_requests"],
            "oldest_pending_ms": status["engine"]["oldest_pending_ms"],
            "publication_p99_ms_bucket": p99,
            "max_schedule_slip_ms": self.max_schedule_slip_ns / 1e6,
            "rss_bytes": rss,
            "sealed_through": status["seal"]["sealed_through"],
            "unsealed_bytes": status["seal"]["unsealed_bytes"],
            **io,
        }
        if self.writer is None:
            self.writer = csv.DictWriter(self.log, fieldnames=list(row))
            self.writer.writeheader()
        self.writer.writerow(row)
        self.log.flush()
        self.last = row
        self.next_sample_ns = now + self.progress_ns
        latency = "-" if p99 is None else (">=5000ms" if p99 == 5_000 else f"<{p99 + 1}ms")
        oldest = row["oldest_pending_ms"] or 0
        print(f"[{phase} {timedelta(seconds=int(elapsed))}] "
              f"published={published:,} rate={rate:,.0f} rows/s "
              f"pending={row['pending_requests']} oldest={oldest:.0f}ms "
              f"p99={latency} RSS={rss / MIB:,.0f}MiB "
              f"sealed_epoch={row['sealed_through']} "
              f"unsealed={row['unsealed_bytes'] / MIB:,.0f}MiB "
              f"foreground_reads={io['foreground_read_syscalls']:,}", flush=True)

    def collect(self, phase="load"):
        now = self.poll()
        if now >= self.next_sample_ns:
            self.sample(now, phase)
        return now

    def wait_until(self, deadline, stopping):
        while not stopping():
            remaining = deadline - self.collect()
            if remaining <= 0:
                return True
            time.sleep(min(remaining / TICK_NS, 0.05))
        return False

    def drain(self):
        deadline = self.processor.clock_ns() + TIMEOUT_S * TICK_NS
        while self.pending:
            if self.collect("drain") >= deadline:
                raise TimeoutError("drain exceeded two minutes")
            if self.pending:
                time.sleep(0.05)
        self.sample(self.processor.clock_ns(), "drained")


def value_at(second, stream_index):
    return float(10 + (second + stream_index) % 31)


def verify_samples(snapshot, streams, terminals, submitted_batches):
    # Fixed-size probes span the beginning, middle and end, including sealed history.
    if not submitted_batches:
        return
    for batch in (0, submitted_batches // 2, submitted_batches - 1):
        second, offset = divmod(batch, BATCHES_PER_SECOND)
        timestamp = BASE_NS + second * TICK_NS
        for i in (offset * BATCH_SIZE, (offset + 1) * BATCH_SIZE - 1):
            expected = value_at(second, i)
            if snapshot.value(streams[i], timestamp) != expected:
                raise AssertionError(f"wrong source value for stream {i} at second {second}")
            if snapshot.value(terminals[i], timestamp) != (expected if expected > 25 else None):
                raise AssertionError(f"wrong derived value for stream {i} at second {second}")


def run(args, stopping):
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    database = output / "state.duckdb"
    batches = args.seconds * BATCHES_PER_SECOND
    config = Config(streams=STREAMS, width=STREAMS, batch_size=BATCH_SIZE,
                    rate_hz=BATCHES_PER_SECOND, batches=batches, workers=args.workers,
                    warmup_batches=0, report_capacity=128, sample_interval=args.progress_seconds)
    plan, terminals = build(config)
    streams = [source_stream(i) for i in range(STREAMS)]
    with open(_native.__file__, "rb") as library:
        native_sha256 = hashlib.file_digest(library, "sha256").hexdigest()
    write_json(output / "environment.json", {
        "git": revision(), "source_sha256": source_digest(), "native_build": build_info(),
        "native_path": _native.__file__, "native_sha256": native_sha256,
        "platform": platform.platform(), "python": sys.version,
        "python_package_version": importlib.metadata.version("escapement-db"),
        "cpu_affinity": sorted(os.sched_getaffinity(0)),
        "duration_seconds": args.seconds, "progress_seconds": args.progress_seconds,
        "workload": config.to_dict(),
    })
    print(f"Escapement soak for {timedelta(seconds=args.seconds)} at {STREAMS:,} readings/s",
          flush=True)
    print(f"Results and database: {output}", flush=True)
    submitted = 0
    state = "failed"
    error = None
    monitor = None
    try:
        with output.joinpath("progress.csv").open("w", newline="") as log, Engine(
            database, workers=args.workers, epoch_requests=config.epoch_requests,
            max_pending_requests=config.max_pending_requests,
        ) as engine:
            processor = engine.start(interval=config.interval, report_capacity=config.report_capacity)
            try:
                receipt = engine.activate("soak-plan", plan)
                processor.read_after(receipt, timeout=TIMEOUT_S)
                processor.take_reports()
                monitor = Monitor(processor, log, args.workers, args.progress_seconds)
                for batch in range(batches):
                    scheduled = monitor.origin_ns + batch * TICK_NS // BATCHES_PER_SECOND
                    if not monitor.wait_until(scheduled, stopping):
                        break
                    second, offset = divmod(batch, BATCHES_PER_SECOND)
                    start = offset * BATCH_SIZE
                    timestamp = BASE_NS + second * TICK_NS
                    rows = [Mutation.put(streams[i], timestamp, value_at(second, i))
                            for i in range(start, start + BATCH_SIZE)]
                    started = processor.clock_ns()
                    slip = started - scheduled
                    if slip >= TIMEOUT_S * TICK_NS:
                        raise TimeoutError("producer fell two minutes behind the offered schedule")
                    monitor.max_schedule_slip_ns = max(monitor.max_schedule_slip_ns, slip)
                    receipt = engine.ingest("soak", str(batch), rows)
                    monitor.pending.append((receipt.sequence, started, scheduled))
                    submitted += 1
                if submitted == batches and monitor.wait_until(
                    monitor.origin_ns + args.seconds * TICK_NS, stopping
                ):
                    state = "complete"
                else:
                    state = "interrupted"
                    print("Draining accepted writes after interrupt.", flush=True)
                monitor.drain()
                if monitor.publication.count != submitted:
                    raise AssertionError("published receipt count differs from accepted count")
                verify_samples(engine.snapshot(), streams, terminals, submitted)
            finally:
                processor.stop(drain=False)
    except (Exception, KeyboardInterrupt) as failure:
        error = f"{type(failure).__name__}: {failure}"
        state = "failed"
    publication = monitor.publication.summary() if monitor else None
    write_json(output / "summary.json", {
        "status": state, "error": error, "target_rows": batches * BATCH_SIZE,
        "submitted_rows": submitted * BATCH_SIZE,
        "publication": publication,
        "scheduled_publication": monitor.scheduled_publication.summary() if monitor else None,
        "peak_sampled_rss_bytes": monitor.peak_rss_bytes if monitor else None,
        "last_sample": monitor.last if monitor else None,
    })
    if error:
        print(error, file=sys.stderr)
    print(f"{state}: {output / 'summary.json'}", flush=True)
    if state == "interrupted":
        return 130
    return 0 if state == "complete" and publication["p99_under_500_ms"] else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new directory for database and results")
    parser.add_argument("--seconds", type=int, default=86_400, help="load duration (default: 86400)")
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--progress-seconds", type=int, default=5)
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("the soak uses Linux /proc counters")
    if min(args.seconds, args.workers, args.progress_seconds) < 1:
        parser.error("duration, workers and progress interval must be positive")
    if build_info()["debug_assertions"]:
        parser.error("install a release build before running the soak")
    interrupted = False

    def stop_after_submission(_signal, _frame):
        nonlocal interrupted
        interrupted = True

    signal.signal(signal.SIGINT, stop_after_submission)
    sys.exit(run(args, lambda: interrupted))


if __name__ == "__main__":
    main()
