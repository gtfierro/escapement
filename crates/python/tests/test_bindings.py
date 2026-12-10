import ctypes
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from threading import Barrier, Event
import time

import polars as pl
import pyarrow as pa
import pytest

from escapement import Capacity, Closed, Engine, Fault, NotFound, Receipt, Refused, Timeout

SECOND = 1_000_000_000
MINUTE = 60 * SECOND

FUNCTIONS = '''
import polars as pl

def emit(ctx, value):
    time = pl.Series([ctx["anchor_ns"]], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return {"value": pl.DataFrame({"time": time, "value": [float(value)]})}

def mean(frame, ctx):
    return emit(ctx, frame["value"].mean())

def alarm(frame, ctx):
    return emit(ctx, frame["value"].max() > 25)

def total(frame, ctx):
    return emit(ctx, frame["value"].sum())
'''


def graph(module, digest, *definitions):
    """Canonical plan rows for the test's one instance per template."""
    plan = {"templates": [], "instances": [], "bindings": []}
    for name, function, shape, sources in definitions:
        extra = {}
        if function == "total":
            extra["prev"] = {
                "reach": {"latest": {"max_age": None}}, "reads": {"own_ports": ["value"]},
                "driving": False,
            }
        plan["templates"].append({
            "id": name,
            "definition": {
                "function": {
                    "module": module, "name": function, "digest": digest, "mode": "per_window",
                },
                "window": (
                    {"anchors": {"grid": {"origin": 0, "step": shape}}, "body": "bucket"}
                    if shape else {"anchors": {"instant": {}}, "body": "point"}
                ),
                "roles": {
                    "x": {"reach": {"span": {"before": 0, "after": 0}}, "reads": "bound", "driving": True},
                    **extra,
                },
                "ports": ["value"],
                "freshness": "synchronous",
            },
            "annotations": None,
        })
        plan["instances"].append({
            "template": name, "key": "a", "parameters": {}, "outputs": {"value": name},
            "annotations": None,
        })
        plan["bindings"].extend({
            "template": name, "instance": "a", "stream": stream, "role": "x",
            "valid_from": None, "valid_to": None, "context": "",
        } for stream in sources)
    return plan


def install(directory, code=FUNCTIONS, module="functions"):
    path = directory / (module.replace(".", "/") + ".py")
    path.write_text(code, encoding="utf-8")
    return sha256(path.read_bytes()).hexdigest()


def rows(*readings):
    return pa.table({
        "stream": pa.array([r[0] for r in readings], type=pa.string()),
        "time": pa.array([r[1] for r in readings], type=pa.int64()),
        "number": pa.array([r[2] if isinstance(r[2], (float, int)) else None for r in readings], type=pa.float64()),
        "text": pa.array([r[2] if isinstance(r[2], str) else None for r in readings], type=pa.string()),
    })


def table(batches):
    return pa.RecordBatchReader.from_stream(batches).read_all()


def value(snapshot, stream):
    return table(snapshot.read([stream]))["number"][0].as_py()


class ArrowArray(ctypes.Structure):
    pass


ArrowArray._fields_ = [
    ("length", ctypes.c_int64), ("null_count", ctypes.c_int64), ("offset", ctypes.c_int64),
    ("n_buffers", ctypes.c_int64), ("n_children", ctypes.c_int64),
    ("buffers", ctypes.POINTER(ctypes.c_void_p)),
    ("children", ctypes.POINTER(ctypes.POINTER(ArrowArray))),
    ("dictionary", ctypes.POINTER(ArrowArray)),
    ("release", ctypes.c_void_p), ("private_data", ctypes.c_void_p),
]


class ArrowStream(ctypes.Structure):
    _fields_ = [(name, ctypes.c_void_p) for name in
                ("get_schema", "get_next", "get_last_error", "release", "private_data")]


class ObserveBuffers:
    """Record the engine's actual C buffer addresses on their way to the consumer."""

    def __init__(self, batches):
        self.capsule = batches.__arrow_c_stream__()
        self.addresses = []
        capsule_pointer = ctypes.pythonapi.PyCapsule_GetPointer
        capsule_pointer.argtypes = (ctypes.py_object, ctypes.c_char_p)
        capsule_pointer.restype = ctypes.c_void_p
        pointer = capsule_pointer(self.capsule, b"arrow_array_stream")
        stream = ctypes.cast(pointer, ctypes.POINTER(ArrowStream))
        callback = ctypes.CFUNCTYPE(
            ctypes.c_int, ctypes.POINTER(ArrowStream), ctypes.POINTER(ArrowArray),
        )
        original = callback(stream.contents.get_next)

        @callback
        def observe(state, out):
            code = original(state, out)
            if code == 0 and out.contents.release:
                # Values buffers of UTC time and number.
                self.addresses.append(tuple(
                    out.contents.children[i].contents.buffers[1] for i in (1, 2)
                ))
            return code

        self.observe = observe
        stream.contents.get_next = ctypes.cast(observe, ctypes.c_void_p).value

    def __arrow_c_stream__(self, requested_schema=None):
        return self.capsule


def test_arrow_round_trip_and_buffer_ownership(tmp_path):
    with Engine.open(tmp_path / "data.duckdb") as engine:
        source = pl.DataFrame({
            "stream": ["z", "a", "a"],
            "time": pl.Series([30, 10, 20], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC")),
            "number": [3.0, 1.0, None],
            "text": [None, None, "offline"],
        })
        receipt = engine.write("probe", "polars", source)
        # Exercise the array import without the stream method.
        class ArrayExport:
            def __arrow_c_array__(self, requested_schema=None):
                return rows(("a", 40, 4.0)).to_batches()[0].__arrow_c_array__(requested_schema)

        receipt = engine.write("probe", "pyarrow", ArrayExport())
        snapshot = engine.snapshot(after=receipt)
        observed = ObserveBuffers(snapshot.read(["z", "a", "a"]))
        batch = pa.RecordBatchReader.from_stream(observed).read_next_batch()
        assert batch.column(0).to_pylist() == ["a", "a", "a", "z"]
        assert batch.column(2).to_pylist() == [1.0, None, 4.0, 3.0]
        assert batch.column(3).to_pylist() == [None, "offline", None, None]
        assert [observed.addresses[0][i] for i in (0, 1)] == [
            batch.column(i).buffers()[1].address for i in (1, 2)
        ]

        # A second one-shot stream can be consumed directly by Polars.
        observed = ObserveBuffers(snapshot.read(["z", "a"]))
        frame = pl.from_arrow(observed, rechunk=False)
        assert frame["number"].to_list() == [1.0, None, 4.0, 3.0]
        assert frame["text"].to_list() == [None, "offline", None, None]
        assert frame["time"].dtype == pl.Datetime("ns", "UTC")
        assert frame["number"].to_arrow().buffers()[1].address == observed.addresses[0][1]

        empty = table(snapshot.read(["a"], limit=0))
        assert empty.num_rows == 0 and empty.schema == batch.schema
        batches = snapshot.read(["z"], limit=1)
        assert table(batches).num_rows == 1
        with pytest.raises(Closed):
            batches.__arrow_c_stream__()


def test_prune_respects_snapshot_and_reader_leases(tmp_path):
    with Engine.open(tmp_path / "leases.duckdb", batch_rows=1) as engine:
        first = engine.write("probe", "first", rows(("a", 10, 1.0), ("a", 20, 2.0)))
        snapshot = engine.snapshot(after=first)
        initial = snapshot.epoch
        later = engine.write("probe", "later", rows(("a", 10, 3.0), ("a", 20, 4.0)))
        head = engine.snapshot(after=later).epoch

        assert engine.prune(head) == initial
        stream = snapshot.read(["a"], limit=2)
        del snapshot
        with pa.RecordBatchReader.from_stream(stream) as reader:
            assert reader.read_next_batch()["number"].to_pylist() == [1.0]
            assert engine.prune(head) == initial
            assert reader.read_next_batch()["number"].to_pylist() == [2.0]
        assert engine.prune(head) == head
        with pytest.raises(Refused, match="retention"):
            engine.snapshot(initial)


def test_backup_copies_one_epoch_and_the_copy_resumes(tmp_path):
    copy = tmp_path / "copy.duckdb"
    with Engine.open(tmp_path / "store.duckdb") as engine:
        first = engine.write("probe", "first", rows(("a", 10, 1.0), ("a", 20, 2.0)))
        corrected = engine.write("probe", "correct", rows(("a", 10, 3.0)))
        published = engine.snapshot(after=corrected).epoch
        assert engine.backup(copy) == published
        with pytest.raises(Refused, match="already exists"):
            engine.backup(copy)
        later = engine.write("probe", "later", rows(("a", 30, 4.0)))
        engine.snapshot(after=later)
    with Engine.open(copy) as restored:
        assert restored.status()["published"] == published
        snapshot = restored.snapshot()
        assert table(snapshot.read(["a"]))["number"].to_pylist() == [3.0, 2.0]
        assert value(restored.snapshot(restored.epochs_of([first])[0]), "a") == 1.0
        del snapshot
        # The request identities came along: a retry returns the old receipt.
        assert restored.write("probe", "correct", rows(("a", 10, 3.0))) == corrected
        resumed = restored.write("probe", "after", rows(("a", 40, 5.0)))
        assert restored.snapshot(after=resumed).epoch == published + 1


def test_grouped_write_has_one_receipt_and_survives_reopen(tmp_path):
    path = tmp_path / "group.duckdb"
    values = rows(("a", 10, 1.0), ("a", 20, 2.0))
    with Engine.open(path, epoch_requests=1, max_request_rows=1) as engine:
        with pytest.raises(Refused):
            engine.write("probe", "plain", values)
        group = engine.write_group("probe", "group", values.to_reader(max_chunksize=1))
        snapshot = engine.snapshot(after=group)
        assert snapshot.applied == group.sequence
        assert table(snapshot.read(["a"]))["number"].to_pylist() == [1.0, 2.0]
        del snapshot
    with Engine.open(path) as engine:
        assert engine.write_group("probe", "group", values).sequence == group.sequence
        with pytest.raises(Refused, match="another payload"):
            engine.write_group("probe", "group", rows(("a", 10, 9.0)))
        engine.acknowledge_group("probe", "group", group)
        engine.acknowledge_group("probe", "group", group)


def test_catalog_payload_is_published_and_survives_restart(tmp_path):
    path = tmp_path / "catalog.duckdb"
    first_payload = b'{"v":1}'
    second_payload = b'{"v":2}'
    with Engine.open(path, epoch_requests=1) as engine:
        assert engine.snapshot().catalog() is None
        assert engine.snapshot().catalog_revision is None
        admitted = engine.publish_catalog("plant-1", first_payload)
        first = engine.snapshot(after=admitted).epoch
        second_admitted = engine.publish_catalog("plant-2", second_payload)
        second = engine.snapshot(after=second_admitted).epoch
        assert engine.snapshot(first).catalog() == first_payload
        assert engine.snapshot(first).catalog_revision == sha256(first_payload).hexdigest()
        assert engine.snapshot(second).catalog() == second_payload
        assert engine.snapshot(second).catalog_revision == sha256(second_payload).hexdigest()
        # Resending the same catalog request returns the first receipt.
        assert engine.publish_catalog("plant-2", second_payload).sequence == second_admitted.sequence
        with pytest.raises(Refused):
            engine.publish_catalog("empty", b"")

    with Engine.open(path) as engine:
        assert engine.snapshot().catalog() == second_payload
        ordinary = engine.write("probe", "second-value", rows(("a", 20, 2.0)))
        assert engine.snapshot(after=ordinary).catalog() == second_payload
        assert engine.snapshot(first).catalog() == first_payload


def test_minute_mean_alarm_late_correction_and_versions(tmp_path):
    digest = install(tmp_path)
    plan = graph(
        "functions", digest,
        ("mean", "mean", MINUTE, ["probe1", "probe2"]),
        ("alarm", "alarm", None, ["mean"]),
    )
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path], batch_rows=2) as engine:
        seed = engine.write("probe", "initial", rows(("probe1", 10 * SECOND, 20), ("probe2", 40 * SECOND, 22)))
        base = engine.snapshot(after=seed)
        before = engine.status()
        preview = engine.preview(plan)
        assert preview["base"] == base.epoch
        assert preview["instances"][("mean", "a")]["input_rows"] == 2
        assert preview["instances"][("alarm", "a")]["may_change"]
        assert engine.status() == before
        activated = engine.activate("deploy", json.dumps(plan))
        initial = engine.snapshot(after=activated)
        assert (value(initial, "mean"), value(initial, "alarm")) == (21, 0)
        assert initial.plan()["instances"][0]["key"] == "a"
        assert len(initial.plan_versions()["templates"]) == 2

        late = engine.write("probe", "late", rows(("probe1", 50 * SECOND, 24)))
        second = engine.snapshot(after=late)
        assert (value(second, "mean"), value(second, "alarm")) == (22, 0)
        feed = table(second.versions(after=initial.epoch))
        assert feed["stream"].to_pylist() == ["mean", "mean", "probe1"]
        assert feed["until"].to_pylist() == [second.epoch, None, None]

        corrected = engine.write("probe", "correct", rows(("probe2", 40 * SECOND, 40)))
        final = engine.snapshot(after=corrected)
        assert (value(final, "mean"), value(final, "alarm")) == (28, 1)
        assert value(initial, "mean") == 21
        assert value(engine.snapshot(second.epoch), "mean") == 22
        assert final.changed_since(second.epoch, ["probe2"]) == {"probe2": [(40 * SECOND, 40 * SECOND + 1)]}
        assert final.extent(["probe1"]) == [{"stream": "probe1", "count": 2, "first": 10 * SECOND, "last": 50 * SECOND}]
        assert final.extent(["probe1", "never"]) == final.extent(["probe1"])
        assert final.applied == corrected.sequence
        assert engine.snapshot(second.epoch).applied == late.sequence

        assert final.describe(["mean"]) == [
            {"stream": "mean", "kind": "derived", "instance": ("mean", "a"), "behind": None},
        ]
        assert engine.epochs_of([seed, activated, late, corrected]) == [
            base.epoch, initial.epoch, second.epoch, final.epoch,
        ]
        assert [r["epoch"] for r in engine.epochs(second.epoch, 1)] == [final.epoch]


def test_time_bounds_and_arrow_validation(tmp_path):
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    east = timezone(timedelta(hours=5, minutes=30))
    with Engine.open(tmp_path / "data.duckdb") as engine:
        seed = rows(("a", -1000, 1.0), ("a", 0, 2.0), ("a", 1000, "off"))
        receipt = engine.write("probe", "initial", seed)
        snapshot = engine.snapshot(after=receipt)
        start = (epoch - timedelta(microseconds=1)).astimezone(east)
        end = epoch.astimezone(east)
        assert table(snapshot.read(["a"], start=start, end=end))["number"].to_pylist() == [1.0]
        with pytest.raises(Refused, match="timezone-aware"):
            snapshot.read(["a"], start=datetime(1970, 1, 1))
        with pytest.raises(Refused, match="signed 64-bit"):
            snapshot.read(["a"], end=2**64)

        with pytest.raises(Refused, match="both"):
            engine.write("probe", "both", seed.set_column(3, "text", pa.array(["x", None, None])))
        with pytest.raises(Refused, match="timezone-aware"):
            engine.write("probe", "naive", seed.set_column(1, "time", seed["time"].cast(pa.timestamp("ns"))))
        with pytest.raises(Refused, match="finite"):
            engine.write("probe", "nan", rows(("a", 1, float("nan"))))
        with pytest.raises(Refused, match="missing column"):
            engine.write("probe", "empty", pa.table({"z": []}))
        with pytest.raises(Refused, match="integer number"):
            engine.write("probe", "rounding", seed.set_column(2, "number", pa.array([2**53 + 1, 0, 4])))
        assert engine.status()["accepted"] == receipt.sequence

        # Range deletes run before replacement rows. A row of neither
        # value type is a point delete.
        deleted = engine.write("probe", "delete", rows(("a", 0, 11), ("a", 1000, None)),
                               deletes=[("a", None, epoch + timedelta(microseconds=1))])
        final = engine.snapshot(after=deleted)
        assert table(final.read(["a"]))["number"].to_pylist() == [11.0]
        old_epoch = snapshot.epoch
        del snapshot
        assert engine.prune(final.epoch) == final.epoch
        with pytest.raises(Refused, match="retention"):
            engine.snapshot(old_epoch)


def test_concurrent_writers_share_admission(tmp_path):
    with Engine.open(tmp_path / "data.duckdb") as engine:
        threads = 8
        per_thread = 16
        ready = Barrier(threads)

        def submit(i):
            ready.wait(timeout=10)
            return [
                engine.write("probe", f"{i}-{j}", rows((f"s{i}", j, i + j)))
                for j in range(per_thread)
            ]

        with ThreadPoolExecutor(max_workers=threads) as pool:
            receipts = [r for group in pool.map(submit, range(threads)) for r in group]
        assert sorted(r.sequence for r in receipts) == list(range(1, threads * per_thread + 1))
        final = engine.snapshot(after=max(receipts, key=lambda r: r.sequence))
        assert sum(row["count"] for row in final.extent()) == len(receipts)
        assert engine.status()["admissions"] < len(receipts)


def test_receipts_and_deployed_bytes_survive_reopen(tmp_path):
    path = tmp_path / "data.duckdb"
    digest = install(tmp_path)
    configured = graph("functions", digest, ("mean", "mean", MINUTE, ["src"]))
    with Engine.open(path, module_paths=[tmp_path]) as engine:
        engine.activate("deploy", configured)
        receipt = engine.write("probe", "initial", rows(("src", 1, 20)))
        epoch = engine.snapshot(after=receipt).epoch
    (tmp_path / "functions.py").unlink()
    with Engine.open(path, module_paths=[tmp_path]) as engine:
        snapshot = engine.snapshot(after=Receipt(receipt.sequence))
        assert snapshot.epoch == epoch
        assert value(snapshot, "mean") == 20
        assert engine.write("probe", "initial", rows(("src", 1, 20))) == receipt
        engine.activate("held", configured)  # Existing code need not have a source file now.
        correct = engine.write("probe", "corrected", rows(("src", 1, 30)))
        assert value(engine.snapshot(after=correct), "mean") == 30


def test_package_resolves_source_without_importing_its_parent_in_caller(tmp_path):
    package = tmp_path / "sensor_fixture"
    package.mkdir()
    (package / "__init__.py").write_text("OFFSET = 2.0\n", encoding="utf-8")
    digest = install(tmp_path, FUNCTIONS + '''
from . import OFFSET

def offset(frame, ctx):
    return emit(ctx, frame["value"].mean() + OFFSET)
''', "sensor_fixture.functions")
    configured = graph("sensor_fixture.functions", digest, ("offset", "offset", None, ["src"]))
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        engine.activate("deploy", configured)
        receipt = engine.write("probe", "initial", rows(("src", 2, 20)))
        assert value(engine.snapshot(after=receipt), "offset") == 22
        import sys
        assert "sensor_fixture" not in sys.modules


def test_python_function_with_own_output_repairs_later_windows(tmp_path):
    digest = install(tmp_path)
    plan = graph("functions", digest, ("total", "total", None, ["src"]))
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        engine.activate("deploy", plan)
        seed = engine.write("probe", "initial", rows(("src", 1, 2), ("src", 2, 3), ("src", 3, 4)))
        assert table(engine.snapshot(after=seed).read(["total"]))["number"].to_pylist() == [2, 5, 9]
        correct = engine.write("probe", "correct", rows(("src", 1, 20), ("src", 2, None)))
        assert table(engine.snapshot(after=correct).read(["total"]))["number"].to_pylist() == [20, 24]


def gated_plan(directory):
    started, release = directory / "started", directory / "release"
    digest = install(directory, FUNCTIONS + f'''
from pathlib import Path
import time

def gated(frame, ctx):
    Path({str(started)!r}).touch()
    while not Path({str(release)!r}).exists():
        time.sleep(0.005)
    return emit(ctx, frame["value"].sum())
''')
    return graph("functions", digest, ("out", "gated", None, ["src"])), started, release


def test_exceptions_and_wait_releases_the_gil(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    engine = Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path], max_pending=1)
    try:
        installed = engine.activate("deploy", plan)
        engine.snapshot(after=installed)
        receipt = engine.write("probe", "initial", rows(("src", 1, 20)))
        with pytest.raises(Timeout):
            engine.snapshot(after=receipt, timeout=0)
        with pytest.raises(Capacity):
            engine.write("probe", "full", rows(("src", 2, 30)))
        with pytest.raises(NotFound):
            engine.snapshot(after=Receipt(9999))
        with pytest.raises(NotFound, match="unknown"):
            engine.snapshot().describe(["unknown"])
        with pytest.raises(Refused, match="either"):
            engine.snapshot(0, after=receipt)
        with pytest.raises(Refused, match="timeout"):
            engine.snapshot(after=receipt, timeout=float("inf"))
        with pytest.raises(Refused, match="plan"):
            engine.preview({"wrong": "shape"})

        waiting = Event()

        def wait():
            waiting.set()
            return engine.snapshot(after=receipt, timeout=10)

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(wait)
            assert waiting.wait(5)
            deadline = time.monotonic() + 5
            while not started.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert started.exists()
            release.touch()  # Worker can finish only once a Python thread runs this.
            assert value(future.result(timeout=10), "out") == 20
    finally:
        release.touch()
        engine.close()
    with pytest.raises(Closed):
        engine.status()
    with pytest.raises(Fault):
        Engine.open(tmp_path / "absent" / "data.duckdb")


def test_close_without_draining_wakes_a_waiter_and_keeps_the_request(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    path = tmp_path / "data.duckdb"
    engine = Engine.open(path, module_paths=[tmp_path], epoch_requests=1)
    try:
        engine.snapshot(after=engine.activate("deploy", plan))
        first = engine.write("probe", "first", rows(("src", 1, 1.0)))
        deadline = time.monotonic() + 10
        while not started.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert started.exists()
        pending = engine.write("probe", "pending", rows(("src", 2, 2.0)))
        with ThreadPoolExecutor(max_workers=2) as pool:
            waiting = Event()

            def wait():
                waiting.set()
                return engine.snapshot(after=pending, timeout=10)

            waiter = pool.submit(wait)
            assert waiting.wait(5)
            closer = pool.submit(engine.close, drain=False)
            try:
                with pytest.raises(Closed):
                    waiter.result(timeout=5)
            finally:
                release.touch()
            closer.result(timeout=10)
    finally:
        release.touch()
        engine.close(drain=False)
    with Engine.open(path, module_paths=[tmp_path], epoch_requests=1) as engine:
        prior = engine.snapshot(after=first)
        assert table(prior.read(["out"]))["number"].to_pylist() == [1.0]
        later = engine.snapshot(after=pending)
        assert later.epoch > prior.epoch
        assert table(later.read(["out"]))["number"].to_pylist() == [1.0, 2.0]


@pytest.mark.parametrize("entrypoint", ["activate", "publish_catalog"])
def test_activation_captures_inline_module_bytes(tmp_path, entrypoint):
    file = "<generated>"
    code = f"assert __file__ == {file!r}\n{FUNCTIONS}".encode()
    digest = sha256(code).hexdigest()
    name = "inline_calculations"
    plan = graph(name, digest, ("mean", "mean", MINUTE, ["probe"]))
    module = (name, digest, file, False, code)
    with Engine.open(tmp_path / "inline.duckdb", module_paths=[]) as engine:
        engine.snapshot(after=engine.write("src", "seed", rows(("probe", 10, 21.0))))
        if entrypoint == "activate":
            receipt = engine.activate("plan", plan, modules=[module])
        else:
            receipt = engine.publish_catalog("plan", b'{"v":1}', plan, modules=[module])
        assert value(engine.snapshot(after=receipt), "mean") == 21.0
    with Engine.open(tmp_path / "inline.duckdb", module_paths=[]) as engine:
        reading = engine.write("src", "correct", rows(("probe", 10, 25.0)))
        assert value(engine.snapshot(after=reading), "mean") == 25.0


def test_activation_rejects_the_wrong_source_digest(tmp_path):
    install(tmp_path)
    path = tmp_path / "data.duckdb"
    plan = graph("functions", "0" * 64, ("out", "mean", None, ["src"]))
    with Engine.open(path, module_paths=[tmp_path]) as engine:
        with pytest.raises(Refused, match="digest"):
            engine.activate("bad", plan)
        assert engine.status()["accepted"] == 0
        assert engine.snapshot().plan()["templates"] == []


def test_read_filters_values_before_the_limit_and_unknown_streams_are_empty(tmp_path):
    with Engine.open(tmp_path / "values.duckdb", batch_rows=2) as engine:
        readings = [("mixed", 1, 1.0), ("mixed", 2, "a"), ("mixed", 3, 3.0)]
        # The newest number lies behind a run of text.
        readings += [("mixed", t, "late") for t in range(4, 40)]
        receipt = engine.write("probe", "seed", rows(*readings))
        snapshot = engine.snapshot(after=receipt)
        every = table(snapshot.read(["mixed"]))

        newest = table(snapshot.read(["mixed"], limit=1, newest_first=True, values="number"))
        assert newest["number"].to_pylist() == [3.0]
        assert newest.schema == every.schema
        numbers = table(snapshot.read(["mixed"], values="number"))
        assert numbers["number"].to_pylist() == [1.0, 3.0]
        assert numbers["text"].null_count == 2
        first_text = table(snapshot.read(["mixed"], limit=2, values="text"))
        assert first_text["text"].to_pylist() == ["a", "late"]
        assert table(snapshot.read(["mixed"], values=None)).num_rows == every.num_rows
        with pytest.raises(Refused, match="values"):
            snapshot.read(["mixed"], values="numeric")

        # A stream nothing has been written to reads as one with no readings.
        for options in ({}, {"limit": 1, "newest_first": True}, {"values": "text"}):
            empty = table(snapshot.read(["never"], **options))
            assert empty.num_rows == 0 and empty.schema == every.schema
        both = table(snapshot.read(["never", "mixed"], limit=1))
        assert both["stream"].to_pylist() == ["mixed"]
        assert table(snapshot.versions(["never"])).num_rows == 0
        assert snapshot.changed_since(0, ["never"]) == {}
        with pytest.raises(NotFound, match="never"):
            snapshot.describe(["never"])


def eventually(done, seconds=10):
    deadline = time.monotonic() + seconds
    while not done():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_history_epochs_prune_as_epochs_publish_and_spare_pins(tmp_path):
    with pytest.raises(Refused, match="history_epochs"):
        Engine.open(tmp_path / "refused.duckdb", history_epochs=0)
    with Engine.open(tmp_path / "history.duckdb", history_epochs=1) as engine:
        def publish(n):
            receipt = engine.write("probe", f"w{n}", rows(("a", 10, float(n))))
            return engine.snapshot(after=receipt).epoch

        first = publish(1)
        eventually(lambda: engine.status()["retention"] == first)
        pinned = engine.snapshot()
        for n in (2, 3):
            publish(n)
        assert engine.status()["retention"] == first
        assert value(pinned, "a") == 1.0
        del pinned
        latest = publish(4)
        eventually(lambda: engine.status()["retention"] == latest)
        status = engine.status()
        assert status["prune_fault"] is None
        with pytest.raises(Refused, match="retention"):
            engine.snapshot(first)


def test_close_reports_its_timeout_and_a_later_close_waits_again(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    path = tmp_path / "data.duckdb"
    engine = Engine.open(path, module_paths=[tmp_path], epoch_requests=1)
    try:
        engine.snapshot(after=engine.activate("deploy", plan))
        engine.write("probe", "first", rows(("src", 1, 1.0)))
        eventually(started.exists)
        engine.write("probe", "pending", rows(("src", 2, 2.0)))
        assert engine.close(timeout=0.1) is False
        # Still stopping: requests are refused, but the engine reports.
        with pytest.raises(Closed):
            engine.write("probe", "late", rows(("src", 3, 3.0)))
        assert engine.status()["pending"] == 2
        with pytest.raises(Refused, match="timeout"):
            engine.close(timeout=-1)
        release.touch()
        assert engine.close(timeout=30) is True
        assert engine.close() is True
        with pytest.raises(Closed):
            engine.status()
    finally:
        release.touch()
        engine.close(drain=False)
    with Engine.open(path, module_paths=[tmp_path]) as engine:
        status = engine.status()
        assert status["pending"] == 0 and status["accepted"] == 3


def test_close_admits_or_refuses_each_concurrent_write(tmp_path):
    path = tmp_path / "racing.duckdb"
    engine = Engine.open(path)
    receipts = []

    def send(sender):
        for n in range(10**6):
            try:
                receipts.append(engine.write(f"sender-{sender}", str(n), rows(("a", n, 1.0))))
            except Capacity:
                continue
            except Closed:
                return

    with ThreadPoolExecutor(4) as pool:
        senders = [pool.submit(send, sender) for sender in range(4)]
        time.sleep(0.3)
        assert engine.close() is True
        for sender in senders:
            sender.result(timeout=30)
    with Engine.open(path) as engine:
        status = engine.status()
        assert receipts
        assert sorted(r.sequence for r in receipts) == list(range(1, len(receipts) + 1))
        assert status["accepted"] == status["applied"] == len(receipts)


def test_status_reports_building_progress_while_epoch_runs(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    with Engine.open(tmp_path / "progress.duckdb", module_paths=[tmp_path]) as engine:
        assert engine.status()["building"] is None
        engine.snapshot(after=engine.activate("deploy", plan))
        assert engine.status()["building"] is None
        receipt = engine.write("probe", "slow", rows(("src", 1, 7.0)))
        eventually(started.exists)
        status = engine.status()
        building = status["building"]
        assert building is not None
        assert building["epoch"] == status["published"] + 1
        assert building["phase"] in ("building", "publishing")
        assert building["instances_total"] == 1
        assert building["instances_done"] <= building["instances_total"]
        assert set(building) == {
            "epoch", "phase", "instances_total", "instances_done",
            "windows_done", "output_rows",
        }
        release.touch()
        snap = engine.snapshot(after=receipt)
        assert value(snap, "out") == 7.0
        assert engine.status()["building"] is None


def test_opt_in_batch_function_through_engine(tmp_path):
    code = """
import polars as pl

def clean(rows, context):
    values = rows["value"]
    mean = values.mean()
    sigma = values.std(ddof=0)
    if mean is None:
        return {"out": rows.select("time", "value", "text")}
    keep = pl.col("value").is_null() | ((pl.col("value") - mean).abs() <= 2 * sigma)
    return {"out": rows.filter(keep).select("time", "value", "text")}

def clean_batch(rows, windows, inputs, context):
    mean = pl.col("value").mean().over("window")
    sigma = pl.col("value").std(ddof=0).over("window")
    keep = pl.col("value").is_null() | ((pl.col("value") - mean).abs() <= 2 * sigma)
    return {"out": rows.filter(keep).select("window", "time", "value", "text")}

clean.__escapement_batch__ = clean_batch
""".encode()
    digest = sha256(code).hexdigest()
    hour = 3_600_000_000_000
    t0 = 1_800_000_000_000_000_000
    plan = {
        "templates": [{
            "id": "hourly",
            "definition": {
                "function": {"module": "hourly_batch", "name": "clean", "digest": digest},
                "window": {"anchors": {"grid": {"origin": 0, "step": hour}}, "body": "bucket"},
                "roles": {"x": {"reach": {"span": {"before": 0, "after": 0}}, "reads": "bound", "driving": True}},
                "ports": ["out"],
                "freshness": "synchronous",
            },
            "annotations": None,
        }],
        "instances": [
            {"template": "hourly", "key": f"s{i}", "parameters": {},
             "outputs": {"out": f"s{i}-clean"}, "annotations": None}
            for i in range(4)
        ],
        "bindings": [
            {"template": "hourly", "instance": f"s{i}", "role": "x", "stream": f"s{i}",
             "valid_from": None, "valid_to": None, "context": ""}
            for i in range(4)
        ],
    }
    data = []
    for i in range(4):
        for j in range(11):
            data.append((f"s{i}", t0 + j * 1000, float(j % 5)))
        data.append((f"s{i}", t0 + 11_000, 100.0))  # outlier
        data.append((f"s{i}", t0 + 12_000, "FAULT"))  # text preserved
        # Text-only hour
        data.append((f"s{i}", t0 + hour + 5, "CAL"))
    with Engine.open(tmp_path / "batch.duckdb", workers=2) as engine:
        engine.snapshot(after=engine.write("src", "seed", rows(*data)))
        receipt = engine.activate(
            "deploy", plan,
            modules=[("hourly_batch", digest, "hourly_batch.py", False, code)],
        )
        snap = engine.snapshot(after=receipt)
        for i in range(4):
            out = table(snap.read([f"s{i}-clean"]))
            assert out.num_rows == 13  # 11 normal + FAULT + CAL (100.0 dropped)
            assert 100.0 not in out["number"].to_pylist()
            assert [x for x in out["text"].to_pylist() if x is not None] == ["FAULT", "CAL"]


def test_chunked_backfill_completes_across_epochs_and_live_writes(tmp_path):
    code = """
import polars as pl

def clean(rows, context):
    values = rows["value"]
    mean = values.mean()
    sigma = values.std(ddof=0)
    if mean is None:
        return {"out": rows.select("time", "value", "text")}
    keep = pl.col("value").is_null() | ((pl.col("value") - mean).abs() <= 2 * sigma)
    return {"out": rows.filter(keep).select("time", "value", "text")}

def clean_batch(rows, windows, inputs, context):
    mean = pl.col("value").mean().over("window")
    sigma = pl.col("value").std(ddof=0).over("window")
    keep = pl.col("value").is_null() | ((pl.col("value") - mean).abs() <= 2 * sigma)
    return {"out": rows.filter(keep).select("window", "time", "value", "text")}

clean.__escapement_batch__ = clean_batch
""".encode()
    digest = sha256(code).hexdigest()
    hour = 3_600_000_000_000
    t0 = 1_800_000_000_000_000_000
    plan = {
        "templates": [{
            "id": "hourly",
            "definition": {
                "function": {"module": "hourly_chunked", "name": "clean", "digest": digest},
                "window": {"anchors": {"grid": {"origin": 0, "step": hour}}, "body": "bucket"},
                "roles": {"x": {"reach": {"span": {"before": 0, "after": 0}}, "reads": "bound", "driving": True}},
                "ports": ["out"],
                "freshness": "synchronous",
            },
            "annotations": None,
        }],
        "instances": [
            {"template": "hourly", "key": f"s{i}", "parameters": {},
             "outputs": {"out": f"s{i}-clean"}, "annotations": None}
            for i in range(6)
        ],
        "bindings": [
            {"template": "hourly", "instance": f"s{i}", "role": "x", "stream": f"s{i}",
             "valid_from": None, "valid_to": None, "context": ""}
            for i in range(6)
        ],
    }
    # 6 streams x 6 hours x 12 readings = 432 rows (> backfill_budget_rows=60)
    data = []
    for i in range(6):
        for h in range(6):
            for j in range(12):
                val = 100.0 if j == 11 else float(j % 5)
                data.append((f"s{i}", t0 + h * hour + j * 1000, val))

    path = tmp_path / "chunked.duckdb"
    with Engine.open(path, workers=2, backfill_budget_rows=60) as engine:
        engine.snapshot(after=engine.write("src", "seed", rows(*data)))
        receipt = engine.activate(
            "deploy", plan,
            modules=[("hourly_chunked", digest, "hourly_chunked.py", False, code)],
        )
        # Activation epoch publishes immediately with backfilling records.
        act_snap = engine.snapshot(after=receipt)
        desc = act_snap.describe([f"s{i}-clean" for i in range(6)])
        assert all(d["behind"] is not None and d["behind"]["reason"] == "backfilling" for d in desc)

        # Submit a live write while backfilling (adds hour 6 on s0).
        live_rows = [(f"s0", t0 + 6 * hour + j * 1000, 100.0 if j == 11 else float(j % 5)) for j in range(12)]
        live_receipt = engine.write("src", "live", rows(*live_rows))
        engine.snapshot(after=live_receipt)

        # Wait for chunked backfill to finish across multiple epochs.
        eventually(lambda: engine.status()["backfilling"] is None, seconds=30)
        final = engine.snapshot()
        assert final.epoch > act_snap.epoch + 1
        assert all(d["behind"] is None for d in final.describe([f"s{i}-clean" for i in range(6)]))
        assert table(final.read(["s0-clean"])).num_rows == 7 * 11
        for i in range(1, 6):
            assert table(final.read([f"s{i}-clean"])).num_rows == 6 * 11

    # Also verify closing mid-backfill and reopening resumes from durable maintenance records.
    restart_path = tmp_path / "chunked_restart.duckdb"
    with Engine.open(restart_path, workers=1, backfill_budget_rows=60) as engine:
        engine.snapshot(after=engine.write("src", "seed", rows(*data)))
        receipt = engine.activate(
            "deploy", plan,
            modules=[("hourly_chunked", digest, "hourly_chunked.py", False, code)],
        )
        engine.snapshot(after=receipt)
    # Reopen: driver resumes any remaining Backfilling records automatically.
    with Engine.open(restart_path, workers=2, backfill_budget_rows=60) as engine:
        eventually(lambda: engine.status()["backfilling"] is None, seconds=30)
        snap = engine.snapshot()
        assert all(d["behind"] is None for d in snap.describe([f"s{i}-clean" for i in range(6)]))
        for i in range(6):
            assert table(snap.read([f"s{i}-clean"])).num_rows == 6 * 11


def test_duckdb_memory_limit_option(tmp_path):
    with Engine.open(tmp_path / "mem_str.duckdb", workers=1, memory_limit="256MiB") as engine:
        engine.snapshot(after=engine.write("src", "w1", rows(("s0", 1, 1.0))))
        assert table(engine.snapshot().read(["s0"])).num_rows == 1

    with Engine.open(tmp_path / "mem_int.duckdb", workers=1, memory_limit=256 * 1024 * 1024) as engine:
        engine.snapshot(after=engine.write("src", "w1", rows(("s0", 1, 2.0))))
        assert table(engine.snapshot().read(["s0"])).num_rows == 1

    for bad in (0, -1, "", "8XB", True):
        with pytest.raises(Refused):
            Engine.open(tmp_path / "mem_bad.duckdb", workers=1, memory_limit=bad)


