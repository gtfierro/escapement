"""Time the public Python API on the fixture loaded by escapement-engine-bench."""

import argparse
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from pathlib import Path
from queue import SimpleQueue
from statistics import median, mean
from threading import Barrier
from time import perf_counter, sleep

import pyarrow as pa

from escapement import Engine

SECOND = 1_000_000_000
MINUTE = 60 * SECOND
HOUR = 60 * MINUTE
DAY = 24 * HOUR
TIMEOUT = 180
WORKERS = 4

CODE = '''
import polars as pl

def aggregate(rows, ctx):
    time = pl.Series([ctx["anchor_ns"]], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return {"p": pl.DataFrame({"time": time, "value": [rows["value"].mean()]})}
'''


def plan(digest, *, template, source, output, width, freshness):
    window = (
        {"anchors": {"grid": {"origin": 0, "step": width}}, "body": "bucket"}
        if width else {"anchors": {"instant": {}}, "body": "point"}
    )
    return {
        "templates": [{
            "id": template,
            "definition": {
                "function": {
                    "module": "benicia_bench_functions", "name": "aggregate",
                    "digest": digest,
                },
                "window": window,
                "roles": {"x": {
                    "reach": {"span": {"before": 0, "after": 0}},
                    "reads": "bound", "driving": True,
                }},
                "ports": ["p"],
                "freshness": freshness,
            },
            "annotations": None,
        }],
        "instances": [{
            "template": template, "key": "a", "parameters": {},
            "outputs": {"p": output}, "annotations": None,
        }],
        "bindings": [{
            "template": template, "instance": "a", "role": "x", "stream": source,
            "valid_from": None, "valid_to": None, "context": "",
        }],
    }


def batch(stream, times, numbers):
    return pa.record_batch({
        "stream": pa.array([stream] * len(times), type=pa.string()),
        "time": pa.array(times, type=pa.int64()),
        "number": pa.array(numbers, type=pa.float64()),
        "text": pa.nulls(len(times), type=pa.string()),
    })


def count(batches):
    return sum(batch.num_rows for batch in pa.RecordBatchReader.from_stream(batches))


def timed(label, call, runs=7):
    call()
    elapsed = []
    for _ in range(runs):
        started = perf_counter()
        call()
        elapsed.append(perf_counter() - started)
    print(f"{label:<48} {median(elapsed) * 1000:9.2f} ms", flush=True)


def once(label, call):
    started = perf_counter()
    result = call()
    print(f"{label:<48} {(perf_counter() - started) * 1000:9.2f} ms", flush=True)
    return result


def read_cost(engine, args, digest):
    start, end = args.start, args.end
    days = (end - start) // DAY
    day = start + (days // 2) * DAY
    names = [f"s{i}" for i in range(args.streams)]
    ten = names[::max(1, args.streams // 10)][:10]
    seed = engine.snapshot()

    timed("read: one stream, one day",
          lambda: count(seed.read(["s0"], start=day, end=day + DAY)))
    timed("read: ten streams, one day",
          lambda: count(seed.read(ten, start=day, end=day + DAY)))
    timed("read: one stream, full history",
          lambda: count(seed.read(["s0"], start=start, end=end)))
    timed("read: newest per stream, one day",
          lambda: count(seed.read(names, start=end - DAY, end=end, limit=1, newest_first=True)))
    timed("read: newest three per stream, unbounded",
          lambda: count(seed.read(names, limit=3, newest_first=True)))
    timed("extent: all streams, one day", lambda: seed.extent(start=day, end=day + DAY))
    timed("extent: all streams, unbounded", seed.extent, runs=3)

    active = plan(digest, template="hourly", source="s0", output="hourly",
                  width=HOUR, freshness="synchronous")
    preview = once("deploy: preview", lambda: engine.preview(active))
    assert preview["instances"][("hourly", "a")]["input_rows"] == days * 1440

    def deploy():
        receipt = engine.activate("activate-hourly", active)
        return engine.snapshot(after=receipt, timeout=TIMEOUT)

    deployed = once("deploy: activation through publication", deploy)
    assert count(deployed.read(["hourly"])) == days * 24
    times = [day + i * MINUTE for i in range(1440)]
    values = [(t // MINUTE % 1000) / 10 + 9.0 for t in times]
    data = batch("s0", times, values)

    def correct():
        receipt = engine.write("bench", "correct-day", data)
        return engine.snapshot(after=receipt, timeout=TIMEOUT)

    corrected = once("correct one stream's day through publication", correct)
    assert corrected.epoch > deployed.epoch
    timed("historical read: one stream, corrected day",
          lambda: count(deployed.read(["s0"], start=day, end=day + DAY)))
    timed("changed_since: one stream, corrected day",
          lambda: corrected.changed_since(deployed.epoch, ["s0"]))
    return active


def p95(samples):
    ordered = sorted(samples)
    return ordered[min(len(ordered) - 1, (95 * len(ordered) + 99) // 100 - 1)]


def live(engine, end, *, writers, epoch_requests):
    """Measure admission across writers and receipt waits on a reader thread."""
    total = 256
    before = engine.status()
    queue = SimpleQueue()
    ready = Barrier(writers + 1)
    start = end + (epoch_requests * 16 + writers) * total * SECOND
    requests = [
        [batch(f"bench_live_{writer}", [start + step * SECOND], [writer + step])
         for step in range(total // writers)]
        for writer in range(writers)
    ]

    def send(writer):
        ready.wait(timeout=TIMEOUT)
        for step, data in enumerate(requests[writer]):
            receipt = engine.write("bench", f"live-{epoch_requests}-{writers}-{writer}-{step}", data)
            queue.put((receipt, perf_counter()))

    def receive():
        latencies = []
        while (item := queue.get()) is not None:
            receipt, admitted = item
            engine.snapshot(after=receipt, timeout=TIMEOUT)
            latencies.append((perf_counter() - admitted) * 1000)
        return latencies

    with ThreadPoolExecutor(max_workers=writers + 1) as pool:
        receiver = pool.submit(receive)
        jobs = [pool.submit(send, i) for i in range(writers)]
        started = perf_counter()
        try:
            ready.wait(timeout=TIMEOUT)
            for job in jobs:
                job.result()
            elapsed = perf_counter() - started
        finally:
            queue.put(None)
        latency = receiver.result()

    status = engine.status()
    assert len(latency) == total and status["accepted"] - before["accepted"] == total
    transactions = status["admissions"] - before["admissions"]
    epochs = engine.epochs(before["published"])
    sizes = [last - first + 1 for first, last in (record["requests"] for record in epochs)]
    print(f"live: {writers} writers, epoch_requests={epoch_requests:<3} "
          f"{total / elapsed:8.1f} requests/s, {transactions:3} commits, "
          f"{mean(sizes):5.2f} requests/epoch, receipt p50 {median(latency):7.2f} ms "
          f"p95 {p95(latency):7.2f} ms", flush=True)


def refresh_lag(engine, args, digest, active):
    refresh = plan(digest, template="live", source="refresh_input", output="refresh_output",
                   width=None, freshness="asynchronous")
    activated = engine.activate("add-refresh", {key: active[key] + refresh[key] for key in active})
    engine.snapshot(after=activated, timeout=TIMEOUT)

    queue = SimpleQueue()

    def observe():
        pending = deque()
        complete = False
        elapsed = []
        deadline = perf_counter() + TIMEOUT
        while not complete or pending:
            if perf_counter() > deadline:
                raise TimeoutError(f"refresh did not catch up within {TIMEOUT}s")
            while not complete and not queue.empty():
                item = queue.get()
                if item is None:
                    complete = True
                else:
                    pending.append(item)
            if pending:
                extent = engine.snapshot().extent(["refresh_output"])
                if extent:
                    latest = extent[0]["last"]
                    while pending and pending[0][0] <= latest:
                        _, admitted = pending.popleft()
                        elapsed.append((perf_counter() - admitted) * 1000)
            sleep(0.05)
        return elapsed

    ticks = 30
    with ThreadPoolExecutor(max_workers=1) as pool:
        measured = pool.submit(observe)
        try:
            for i in range(ticks):
                time = args.end + i * MINUTE
                engine.write("bench", f"refresh-{i}", batch("refresh_input", [time], [i]))
                queue.put((time, perf_counter()))
                sleep(0.1)
        finally:
            queue.put(None)
        latency = measured.result()

    assert len(latency) == ticks
    assert count(engine.snapshot().read(["refresh_output"])) == ticks
    print(f"refresh lag: 1s interval, {ticks} writes at 10 Hz     "
          f"p50 {median(latency):7.2f} ms p95 {p95(latency):7.2f} ms", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument("--schema")
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--streams", type=int, required=True)
    parser.add_argument("--start", type=int, required=True)
    parser.add_argument("--end", type=int, required=True)
    args = parser.parse_args()

    module = args.directory / "benicia_bench_functions.py"
    module.write_text(CODE, encoding="utf-8")
    digest = sha256(module.read_bytes()).hexdigest()

    def open_engine(epoch_requests=128):
        return Engine.open(args.target, schema=args.schema or None, workers=WORKERS,
                           module_paths=[args.directory], epoch_requests=epoch_requests)

    with open_engine() as engine:
        active = read_cost(engine, args, digest)
        live(engine, args.end, writers=1, epoch_requests=128)
        live(engine, args.end, writers=8, epoch_requests=128)

    for size in (1, 16):
        with open_engine(size) as engine:
            live(engine, args.end, writers=8, epoch_requests=size)

    with open_engine() as engine:
        refresh_lag(engine, args, digest, active)


if __name__ == "__main__":
    main()
