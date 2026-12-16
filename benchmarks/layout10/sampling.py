"""Screen fixed-rate samples through Acquirium and a fresh layout 10 store.

One process per cell. The ideal producer generates blocks lazily from an
absolute clock, so even late writes owe every intervening sample. Event
drivers receive the same sequence one observation at a time. Only receipt
observers wait for publication. Their times include scheduling delay.
"""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event, Thread
from time import monotonic_ns as now, sleep

import numpy as np
import polars as pl
import psutil
from acquirium.core import Core
from acquirium.internals.models import compute_stream_uri
from evidence import benchmark_lock, check_status
from inputs import require

MS = 1_000_000
BASE = 1_700_000_000_000_000_000
SOURCE = "sampling"
CASES = {
    "A": (20, 10, 100), "B": (20, 100, 100), "C": (20, 1000, 100),
    "D": (50, 1000, 100), "E": (100, 1000, 100),
    "E50": (100, 1000, 50),
    **{str(ms): (20, 1000, ms) for ms in (25, 50, 200, 500)},
}


def quantiles(values):
    """Return sample-weighted percentiles and the worst observation."""
    return dict(zip(("p50", "p95", "p99", "max"), np.percentile(values, [50, 95, 99, 100]).round(3).tolist()))


def pause(deadline):
    """Skip the sleep if a previous request overran this deadline."""
    delay = deadline - now()
    if delay > 0:
        sleep(delay / 1e9)


class Run:
    """One ordered source. Its numeric values encode the original sample position."""

    def __init__(self, args):
        self.args = args
        self.n, self.hz, self.ms = CASES[args.case]
        self.step = 10**9 // self.hz
        self.rows = self.n * self.hz * args.seconds
        self.size = self.n * (self.hz * self.ms // 1000)
        self.names = [f"s{i}" for i in range(self.n)]
        self.uris = [str(compute_stream_uri(SOURCE, name)) for name in self.names]
        self.outputs = [f"urn:mean:{i}" for i in range(self.n)]
        self.records = []
        self.stages = ["source"] + (["derived"] if args.derived else [])
        self.futures = []
        self.flushes = 0
        self.lateness = []
        self.sent = 0

    def blocks(self):
        """Model an ideal acquisition buffer and submit real multi-stream frames."""
        key, names = ("stream_name", self.names) if self.args.frames else ("stream_uri", self.uris)
        for i in range(0, self.rows, self.size):
            deadline = self.origin + (i + self.size) // self.n * self.step
            pause(deadline)
            self.flush = now()
            self.flushes += 1
            self.lateness.append((self.flush - deadline) / MS)
            pos = np.arange(i, i + self.size)
            frame = pl.DataFrame({
                key: names * (self.size // self.n),
                "ts": pl.Series(BASE + pos // self.n * self.step).cast(pl.Datetime("ns", "UTC")),
                "value": pos.astype(float),
            })
            if self.args.frames:
                self.driver.insert_observations(frame)
            else:
                self.core.ingest(SOURCE, str(i), frame)

    def ingest(self, source, request_id, frame, **kwargs):
        """Timestamp actual durable requests, including client-side splits."""
        start = now()
        result = self.original(source, request_id, frame, **kwargs)
        accepted = now()
        require(result.rows_inserted == frame.height, "unexpected deduplication")
        rec = dict(rows=frame.height, flush=self.flush, submit=start, admitted=accepted,
                   sequence=result.receipt.sequence)
        # The Arrow client slices this single source in order. Only assign
        # receipt times by position if that assumption holds at the server.
        require(frame["value"].is_sorted() and frame["value"][0] == self.sent
                and frame["value"][-1] == self.sent + frame.height - 1, "reordered sample block")
        self.sent += frame.height
        self.records.append(rec)
        for stage, pool in self.pools.items():
            self.futures.append(pool.submit(self.observe, stage, result.receipt, rec))
        return result

    def observe(self, stage, receipt, rec):
        """Read the cursor independently of the producer and the other cursor."""
        snap = self.core.wait(receipt, timeout=60, derived=stage == "derived")
        rec[stage] = now()
        require(snap.applied >= receipt.sequence, "premature snapshot")
        if stage == "source":
            rec["epoch"] = snap.epoch

    def verify(self):
        """Check all timestamps and values in stream order after the timed drain."""
        snap = self.core.wait_for(self.records[-1]["sequence"], timeout=60, built=True)
        require(not self.core.failures(snap), "failed evaluation")
        for i, stream in enumerate(self.uris):
            pos = np.arange(i, self.rows, self.n)
            timestamps = BASE + (pos // self.n) * self.step
            self.check_stream(snap, stream, timestamps, pos)
            if self.args.derived:
                width = self.hz // 10
                self.check_stream(snap, self.outputs[i], timestamps[::width],
                                  pos.reshape(-1, width).mean(axis=1))

    def check_stream(self, snap, stream, timestamps, values):
        """An exact comparison detects gaps, repeated keys, shifts and stale results."""
        data = pl.from_arrow(list(self.core.batches(stream, snapshot=snap)))
        np.testing.assert_array_equal(data["ts"].cast(pl.Int64).to_numpy(), timestamps)
        np.testing.assert_array_equal(data["value"].to_numpy(), values)

    def measure(self, stack):
        """Collect engine counters and process-tree resource use before verification."""
        self.original = self.core.ingest
        self.core.ingest = self.ingest
        self.pools = {s: stack.enter_context(ThreadPoolExecutor(1)) for s in self.stages}
        before = self.core.engine.status()
        process = psutil.Process()
        samples = []
        stop = Event()

        def sample():
            """Sum CPU and writes across the embedded owner and Python workers."""
            cpu = rss = writes = 0
            for p in [process, *process.children(recursive=True)]:
                try:
                    cpu += sum(p.cpu_times()[:2])
                    rss += p.memory_info().rss
                    writes += p.io_counters().write_bytes
                except psutil.NoSuchProcess:
                    continue
            samples.append((cpu, rss, writes))

        def monitor():
            """Periodically sample the live process tree until the final receipt."""
            while not stop.wait(0.25):
                sample()

        sampler = Thread(target=monitor)
        sample()
        sampler.start()
        self.origin = now()
        try:
            if self.args.driver and not self.args.frames:
                self.events()
            else:
                self.blocks()
            for job in self.futures:
                job.result()
        finally:
            stop.set()
            sampler.join()
            self.core.ingest = self.original
        seconds = (now() - self.origin) / 1e9
        sample()
        after = self.core.engine.status()
        check_status(after)
        require(after["prune_fault"] is None, "prune fault")
        require(sum(r["rows"] for r in self.records) == self.rows, "lost or repeated submissions")
        require(after["accepted"] - before["accepted"] == len(self.records), "unexpected requests")
        self.verify()
        return dict(case=self.args.case, seconds=self.args.seconds, driver=self.args.driver,
                    with_mean=self.args.derived, frames=self.args.frames, rows=self.rows,
                    streams=self.n, hz=self.hz, ms=self.ms,
                    flushes=self.flushes, requests=len(self.records),
                    transactions=after["admissions"] - before["admissions"],
                    epochs=len({r["epoch"] for r in self.records}),
                    settled_rows=after["upkeep"]["settled_rows"] - before["upkeep"]["settled_rows"],
                    cpu_cores=round((samples[-1][0] - samples[0][0]) / seconds, 2),
                    peak_rss_mib=round(max(s[1] for s in samples) / 2**20),
                    writes_mib=round((samples[-1][2] - samples[0][2]) / 2**20, 1),
                    producer_late_ms=quantiles(self.lateness), **self.summary())

    def summary(self):
        """Compute freshness from each sample's own due time, including backlog."""
        stages = ["flush", "submit", "admitted", *self.stages]
        stamps = {s: np.array([r[s] - self.origin for r in self.records]) for s in stages}
        sizes = np.array([r["rows"] for r in self.records])
        due = np.arange(self.rows) // self.n * self.step
        end = self.args.seconds * 10**9
        result = dict(batch_rows=quantiles(sizes),
                      admission_ms=quantiles((stamps["admitted"] - stamps["submit"]) / MS),
                      preparation_ms=quantiles((stamps["submit"] - stamps["flush"]) / MS))
        for stage in stages:
            times = np.repeat(stamps[stage], sizes)
            require(np.all(np.diff(stamps[stage]) >= 0), "out-of-order observations")
            if stage == "derived":
                # A partial aggregate may be queryable before its last input.
                # For each stream, time all contributing samples to that last
                # receipt, even when a bucket straddles several uploads.
                buckets = times.reshape(-1, self.hz // 10, self.n)
                final = np.broadcast_to(buckets[:, -1:, :], buckets.shape)
                result["complete_ms"] = quantiles((final.reshape(-1) - due) / MS)
            latency = (times - due) / MS
            require(latency.min() >= 0, "sample flushed before its deadline")
            data = dict(ms=quantiles(latency), drain_ms=round(float(times[-1] - end) / MS, 3),
                        rows_s=round(self.rows * 1e9 / max(end, int(times[-1])), 1))
            # Inspect unfinished work on the original clock, including the buffer.
            ticks = np.arange(1, self.args.seconds + 1) * 10**9
            done = np.searchsorted(times, ticks, side="right")
            data["backlog"] = (ticks // self.step * self.n - done).tolist()
            data["oldest_ms"] = ((ticks - done // self.n * self.step) / MS).tolist()
            result[stage] = data
        return result

    def install(self):
        """Compile the application wrapper and finish activation before the clock starts."""
        import acquirium as aq
        from acquirium.transforms import Transforms, _window_and_roles
        from sampling_mean import Mean

        declaration = Mean(name="mean", inputs={"x": aq.Query().measurement()}).declaration()
        fn, modules, _ = Transforms(None, None, None)._function(declaration, None, None)
        window, roles = _window_and_roles(declaration)
        definition = dict(function=fn, window=window, roles=roles, ports=["out"])
        plan = dict(
            templates=[dict(id="mean", definition=definition, annotations=None)],
            instances=[dict(template="mean", key=name, parameters={}, annotations=None, outputs={"out": output})
                       for name, output in zip(self.names, self.outputs)],
            bindings=[dict(template="mean", instance=name, role="x", stream=uri,
                           valid_from=None, valid_to=None, context="{}")
                      for name, uri in zip(self.names, self.uris)],
        )
        receipt = self.core.engine.activate("install", plan, modules=modules)
        require(not self.core.failures(self.core.wait(receipt, built=True)), "activation failed")

    def setup_driver(self, stack, root, **options):
        """Use the real buffered driver, client, in-process HTTP routes and manager."""
        from acquirium.Drivers.Driver import EventIngestDriver
        from tests.epoch_helpers import epoch_server

        run = self

        class Sensor(EventIngestDriver):
            def setup(self):
                """Register all streams once, outside the timed interval."""
                self.source_id = SOURCE
                for name in run.names:
                    self.declare(name, value_kind="numeric")

            def _send_batch(self, batch, result):
                """Mark the queue swap before constructing or splitting the upload."""
                run.flush = now()
                run.flushes += 1
                return super()._send_batch(batch, result)

        manager, _, client = stack.enter_context(epoch_server(root / "data", **options))
        self.core = manager.core
        self.driver = Sensor(client, {"server": {"data_dir": str(root)},
                                      "driver": {"flush_delay": self.ms / 1000}})
        self.driver.setup()
        if self.args.frames:
            self.driver.register_declared()
        else:
            self.driver._after_setup()

    def events(self):
        """Deliver individual samples to the event callback on an absolute clock."""
        from datetime import datetime, timedelta, timezone

        base = datetime.fromtimestamp(BASE // 10**9, timezone.utc)
        for tick in range(self.rows // self.n):
            deadline = self.origin + tick * self.step
            pause(deadline)
            stamp = base + timedelta(microseconds=tick * (self.step // 1000))
            for i, name in enumerate(self.names):
                self.driver.add(name, float(tick * self.n + i), stamp)
            self.lateness.append((now() - deadline) / MS)
        pause(self.origin + self.args.seconds * 10**9)
        self.stop_driver()

    def stop_driver(self):
        """Join the flusher once, including on activation or producer failure."""
        if self.driver is not None:
            driver, self.driver = self.driver, None
            driver._shutdown()

    def run(self, root):
        """Use a fresh store per cell with the production worker count."""
        with ExitStack() as stack:
            if self.args.driver:
                self.setup_driver(stack, root)
                stack.callback(self.stop_driver)
            else:
                self.core = stack.enter_context(closing(Core(root / "engine", workers=2)))
            if self.args.derived:
                self.install()
            return self.measure(stack)


def main():
    """Write one summary and its receipt trace only after all checks pass."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("case", choices=CASES)
    parser.add_argument("--seconds", type=int, default=20)
    parser.add_argument("--derived", action="store_true")
    parser.add_argument("--driver", action="store_true", help="use individual event callbacks")
    parser.add_argument("--frames", action="store_true", help="use the driver bulk frame API")
    parser.add_argument("--sustained", action="store_true", help="populate the store and run concurrent upkeep")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    require(not (args.driver and args.frames), "choose one driver path")
    args.driver = args.driver or args.frames
    require(args.seconds > 0, "duration must be positive")
    prefix = Path(args.output)
    if args.sustained:
        from sustained import Sustained

        require(args.case in ("C", "E") and args.frames and args.derived and args.seconds >= 16,
                "sustained trials require C or E, --frames --derived, and at least 16 seconds")
        run = Sustained(args)
    else:
        run = Run(args)
    with benchmark_lock(), TemporaryDirectory(dir=prefix.parent) as root:
        result = run.run(Path(root))
    prefix.with_suffix(".json").write_text(json.dumps(result, indent=2) + "\n")
    with prefix.with_suffix(".jsonl").open("w") as trace:
        for row in run.records:
            trace.write(json.dumps(row | {"origin": run.origin}) + "\n")
    print(prefix.name, result["source"]["rows_s"], result["source"]["ms"], flush=True)


if __name__ == "__main__":
    main()
