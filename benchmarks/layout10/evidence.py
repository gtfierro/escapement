"""Capture replay evidence independently of engine internals.

The producer submits at fixed monotonic deadlines. Source, cursor and
build observations use separate queues so a delayed build never delays
another admission. Their timings include observer queueing. None of
these observations is an engine-internal commit timestamp.
"""

from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from hashlib import sha256
from pathlib import Path
from threading import Event, Lock, Thread
from time import monotonic_ns
from zipfile import ZipFile
import fcntl
import inspect
import json
import math
import os
import platform
import shutil
import subprocess
import sys


from inputs import ARCHIVE, BASELINE, DATABASE, LOCK, PLANS, TRACES, require


def asset_inventory(scratch):
    """Collect sizes and permissions without connecting to the original database."""
    import psutil

    sources = [
        DATABASE, Path(str(DATABASE) + ".wal"), PLANS / "active.json", PLANS / "candidate.json",
        BASELINE / "suite.json", BASELINE / "reference.jsonl", TRACES / "latency.jsonl",
        TRACES / "rss.jsonl", TRACES / "notes.jsonl", LOCK,
    ]
    return {
        "host": platform.node(),
        "platform": platform.platform(),
        "python": sys.version,
        "interpreter": sys.executable,
        "logical_cpus": os.cpu_count(),
        "ram_bytes": psutil.virtual_memory().total,
        "free_bytes": shutil.disk_usage(scratch).free,
        "git_sha": subprocess.check_output(
            ["git", "-C", str(Path(__file__).parent), "rev-parse", "HEAD"], text=True
        ).strip(),
        "assets": {
            str(path): ({"bytes": path.stat().st_size, "mtime_ns": path.stat().st_mtime_ns,
                         "mode": oct(path.stat().st_mode & 0o777)}
                        if path.is_file() else None)
            for path in sources
        },
    }


@contextmanager
def benchmark_lock():
    """Serialize timed runs. Keep the shared lock file and its inode intact."""
    with LOCK.open("rb") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def check_full_run(info, headroom):
    """Require a compatible interpreter, read-only source, and a disk budget."""
    require(platform.python_implementation() == "CPython" and sys.version_info[:3] == (3, 12, 14),
            "the full archive requires CPython 3.12.14")
    require(all(info["assets"].values()), "missing local replay asset")
    for path in [DATABASE, Path(str(DATABASE) + ".wal")]:
        require(not path.stat().st_mode & 0o222, f"writable reference {path}")
    require(headroom and headroom > 0, "supply the measured workspace budget in GB")
    require(info["free_bytes"] >= max(65, headroom) * 10**9, "insufficient free space")


def file_hash(path):
    """Stream a SHA-256 digest without loading the wheel into memory."""
    digest = sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check_wheel(engine, wheel, options):
    """Refuse stale wrappers, mismatched extensions and old feature sets before open."""
    from escapement import _native

    missing = options.keys() - inspect.signature(engine.open).parameters.keys()
    require(not missing and callable(getattr(engine, "flush", None)),
            f"wheel lacks layout 10 Engine.flush or these open options {sorted(missing)}")
    wrapper = Path(inspect.getfile(engine))
    native = Path(_native.__file__)
    with ZipFile(wheel) as package:
        for file in (wrapper, native):
            member = f"escapement/{file.name}"
            require(sha256(package.read(member)).hexdigest() == file_hash(file),
                    f"stale installed wheel component {member}")
    return {"wheel": str(wheel.resolve()), "wheel_sha256": file_hash(wheel),
            "native": str(native), "native_sha256": file_hash(native)}


def footprint(root):
    """Report allocated blocks and visible files separately, tolerating active GC."""
    total = parquet = count = spill = 0
    for path in root.rglob("*"):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            size = path.stat().st_blocks * 512
        except FileNotFoundError:
            continue
        total += size
        if path.suffix == ".parquet":
            count += 1
            parquet += size
        if "spill" in path.parts or ".tmp" in str(path):
            spill += size
    return {"disk_bytes": total, "parquet_bytes": parquet, "parquet_files": count,
            "spill_bytes": spill}


class Evidence:
    """Collect append-only JSONL before summary generation or a possible process exit."""

    def __init__(self, root):
        """Create only a new output tree, always away from historical input files."""
        root = root.resolve()
        for archive in (ARCHIVE, BASELINE, TRACES):
            require(not root.is_relative_to(archive), "refusing an archived output path")
        root.mkdir()
        self.root = root
        self.origin = monotonic_ns()
        self.lock = Lock()
        self.sequences = set()
        self.stopped = Event()
        self._failure = None
        self.events = (root / "events.jsonl").open("x", buffering=1, encoding="utf-8")

    def abort(self, error):
        """Share the first failure across producers, samplers and receipt queues."""
        with self.lock:
            if self._failure is None:
                self._failure = error
                self.stopped.set()

    def worker_done(self, future):
        """Interrupt receipt waits if a background import or maintenance job fails."""
        if not future.cancelled() and (error := future.exception()) is not None:
            self.abort(error)

    def check(self):
        """Propagate the original failure even if a different wait finished first."""
        if self.stopped.is_set():
            raise self._failure

    def log(self, event, **data):
        """Write one event as an indivisible line, including relative monotonic time."""
        with self.lock:
            if event == "admitted":
                require(data["sequence"] not in self.sequences, "duplicate receipt")
                self.sequences.add(data["sequence"])
            entry = {"event": event, "t_ns": monotonic_ns() - self.origin, **data}
            self.events.write(json.dumps(entry, allow_nan=False) + "\n")

    def close(self):
        """Release the event stream once all samplers and observers have joined."""
        self.events.close()


def check_status(status):
    """Assert observable invariants and the minimum status contract on every sample."""
    require(status["settled"] <= status["eligible"] <= status["published"], "invalid S, E or P")
    require(status["evaluated"] <= status["eligible"], "G exceeds E")
    require(status["retention"] <= status["settled"], "R exceeds S")
    for field in ("generation", "change_log", "sealed_files", "pending"):
        require(status[field] >= 0, f"negative {field}")
    for field in ("fault", "evaluator_fault", "upkeep_fault"):
        require(status[field] is None, f"{field} reported {status[field]}")


def profile_clock(clock, origin):
    """Bound the offset between the Rust clock and this trace's origin.

    Take the tightest bracket around a native call. A context switch
    during one sample must not shift every measured commit.
    """
    brackets = []
    for _ in range(16):
        before = monotonic_ns()
        native = clock()
        after = monotonic_ns()
        brackets.append((after - before, (before + after) // 2 - native - origin))
    width, offset = min(brackets)
    return dict(offset_ns=offset, uncertainty_ns=(width + 1) // 2)


@contextmanager
def sampled(engine, evidence):
    """Track the process tree and backlog. Never lose a background exception."""
    import psutil

    stop = Event()
    process = psutil.Process()
    native = getattr(engine, "_inner", None)
    profiling = hasattr(native, "_drain_profile")
    if profiling:
        evidence.log("profile_clock", **profile_clock(native._profile_clock, evidence.origin))

    def transfer():
        """The collector drops instead of blocking a busy writer. Reject any loss."""
        if profiling:
            samples, dropped = native._drain_profile()
            if samples or dropped:
                evidence.log("profile", samples=samples, dropped=dropped)
            require(not dropped, f"lost {dropped} native timing samples")

    def sample():
        """A child can retire during sampling. Other failures invalidate the run."""
        try:
            while not stop.is_set():
                rss = 0
                for proc in [process, *process.children(recursive=True)]:
                    try:
                        rss += proc.memory_info().rss
                    except psutil.NoSuchProcess:
                        pass
                status = engine.status()
                evidence.log("sample", status=status, rss_bytes=rss, **footprint(evidence.root))
                transfer()
                check_status(status)
                stop.wait(1)
        except Exception as error:
            evidence.abort(error)

    check_status(engine.status())
    thread = Thread(target=sample, name="resources")
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join()
        transfer()
    evidence.check()
    check_status(engine.status())


class Requests:
    """Schedule independent receipt observers and keep bulk verification bounded."""

    def __init__(self, engine, evidence, timeout):
        """Use separate executors so waiting for a build cannot block a source probe."""
        self.engine = engine
        self.evidence = evidence
        require(math.isfinite(timeout) and timeout > 0, "invalid observation timeout")
        self.timeout_ns = int(timeout * 1e9)
        self.pools = {kind: ThreadPoolExecutor(2, thread_name_prefix=kind)
                      for kind in ("source", "cursor", "built")}
        self.pending = deque()

    def __enter__(self):
        """Keep observers alive until the producer leaves the block."""
        return self

    def __exit__(self, exc_type, error, traceback):
        """On producer failure stop observers before joining their threads."""
        self.close(error)

    def close(self, error=None):
        """Drain on success and always join workers before the engine closes."""
        if error is not None:
            self.evidence.abort(error)
        try:
            if error is None:
                self.drain()
        finally:
            for pool in self.pools.values():
                pool.shutdown(wait=True, cancel_futures=True)

    def _snapshot(self, receipt, kind, deadline):
        """Poll only the receipt wait. Never repeat admission or payload verification.

        A running native wait cannot be cancelled by Future.cancel(). Return
        to Python at least once a second to notice a failed sibling. All
        probes share the deadline set at admission, including time queued.
        """
        from escapement import Timeout

        while not self.evidence.stopped.is_set():
            remaining = (deadline - monotonic_ns()) / 1e9
            if remaining <= 0:
                raise Timeout(f"{kind} observation expired for receipt {receipt.sequence}")
            try:
                return self.engine.snapshot(after=receipt, derived=kind != "source",
                                            built=kind == "built", timeout=min(1.0, remaining))
            except Timeout:
                if monotonic_ns() >= deadline:
                    raise
        return None

    def built_snapshot(self, receipt):
        """Make the producer's explicit build wait interruptible too."""
        deadline = monotonic_ns() + self.timeout_ns
        snap = self._snapshot(receipt, "built", deadline)
        self.evidence.check()
        return snap

    def submit(self, request, phase, admit, count=0, *, due=None, verify=None, built=False):
        """Return on admission. Completion validation runs independently of the writer."""
        self.evidence.check()
        if due is None:
            due = monotonic_ns()
        self.evidence.log("offered", request=request, phase=phase, rows=count,
                          due_ns=due - self.evidence.origin)
        try:
            receipt = admit()
            admitted = monotonic_ns()
            deadline = admitted + self.timeout_ns
            self.evidence.log("admitted", request=request, phase=phase, sequence=receipt.sequence,
                              admit_ms=(admitted - due) / 1e6)
        except Exception as error:
            self.evidence.abort(error)
            self.evidence.log("failure", request=request, phase=phase, at="admit", error=repr(error))
            raise

        def observe(kind):
            """Record an upper bound for each event and validate its receipt mapping."""
            try:
                snap = self._snapshot(receipt, kind, deadline)
                if snap is None:
                    return
                elapsed = (monotonic_ns() - due) / 1e6
                require(snap.applied >= receipt.sequence, "snapshot predates receipt")
                details = {}
                if kind == "source":
                    require(self.engine.epochs_of([receipt]) == [snap.epoch], "receipt epoch mismatch")
                    if verify is not None:
                        verify(snap)
                        details["confirmed_ms"] = (monotonic_ns() - due) / 1e6
                self.evidence.log("observed", request=request, phase=phase, epoch=snap.epoch,
                                  **{kind + "_ms": elapsed}, **details)
            except Exception as error:
                # Signal from the failing worker. The producer may still be
                # offering requests or waiting for a different receipt.
                self.evidence.abort(error)
                self.evidence.log("failure", request=request, phase=phase, at=kind, error=repr(error))

        # Retire the whole receipt together. Counting individual futures
        # would give the built and source-only paths different window sizes.
        self.pending.append([pool.submit(observe, kind) for kind, pool in self.pools.items()
                             if kind != "built" or built])
        return receipt

    def drain(self, keep=0):
        """Wait in admission order, leaving at most keep receipts in flight."""
        require(keep >= 0, "invalid receipt window")
        while len(self.pending) > keep:
            for future in self.pending.popleft():
                self.evidence.check()
                future.result()
        self.evidence.check()


def distribution(values):
    """Report nearest-rank percentiles, always including the population size."""
    ordered = sorted(values)
    if not ordered:
        return {"n": 0}
    return {"n": len(ordered), "max": ordered[-1],
            **{f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 90, 99)}}


def upkeep_summary(stats, elapsed_ns):
    """Measure through the import flush, including live probes in the denominator.

    These process-lifetime counters cover committed output. Changes include
    native writes and deletes. A low ratio can reflect still-native data.
    """
    changes = stats["settled_rows"]
    busy_ns = stats["cut_ns"] + stats["settle_ns"]
    return {
        **stats, "elapsed_s": elapsed_ns / 1e9,
        "settled_rows_per_elapsed_s": changes * 1e9 / elapsed_ns if elapsed_ns else None,
        "settled_rows_per_busy_s": changes * 1e9 / busy_ns if busy_ns else None,
        "parquet_rows_per_change": stats["parquet_rows"] / changes if changes else None,
        "parquet_bytes_per_change": stats["parquet_bytes"] / changes if changes else None,
    }


def summarize(path):
    """Report per-phase observations, including failed or censored requests."""
    phases = {}
    peaks = {}
    imported = None
    with path.open() as events:
        for line in events:
            row = json.loads(line)
            if row["event"] == "flush" and row["phase"] == "import" and "upkeep" in row["after"]:
                imported = upkeep_summary(row["after"]["upkeep"], row["t_ns"])
            if row["event"] == "sample":
                for name in ("rss_bytes", "disk_bytes", "spill_bytes", "parquet_bytes"):
                    peaks[name] = max(peaks.get(name, 0), row[name])
                continue
            if "request" not in row:
                continue
            phase = phases.setdefault(row["phase"], {"offered": 0, "errors": 0, "metrics": {}})
            phase["offered"] += row["event"] == "offered"
            phase["errors"] += row["event"] == "failure"
            for key, value in row.items():
                if key.endswith("_ms"):
                    phase["metrics"].setdefault(key, []).append(value)
    for phase in phases.values():
        metrics = phase["metrics"]
        phase["missing_source"] = phase["offered"] - len(metrics.get("source_ms", []))
        phase["missing_cursor"] = phase["offered"] - len(metrics.get("cursor_ms", []))
        phase["metrics"] = {name: distribution(values) for name, values in metrics.items()}
    return {"phases": phases, "peaks": peaks, "import_upkeep": imported,
            "commit_gate": "OPEN, source_ms is post-publication observation, not commit time"}
