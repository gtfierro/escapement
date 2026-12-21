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


def built(engine, receipt, timeout=10):
    """The snapshot once `receipt`'s pass has run and the build passes after
    it have built every instance it added or redefined: an activation's
    pass only gives them records with nothing built."""
    return engine.snapshot(after=receipt, built=True, timeout=timeout)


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
        # Pruning stops at the cursor, whose changes the next pass reads.
        assert engine.prune(head) == engine.status()["evaluated"]
        with pytest.raises(Refused, match="retention"):
            engine.snapshot(initial)


def test_status_reports_the_layout_the_store_recorded(tmp_path):
    # The store test `duckdb_replays_pending_requests_after_restart` checks
    # the value against the store_state row; this checks it reaches Python.
    path = tmp_path / "store.duckdb"
    with Engine.open(path) as engine:
        layout = engine.status()["layout"]
        assert isinstance(layout, int) and layout > 0
    with Engine.open(path) as engine:
        assert engine.status()["layout"] == layout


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
        # The write's source epoch, then the pass over it.
        assert restored.snapshot(after=resumed).epoch == published + 2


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


def test_retired_catalog_output_can_become_a_source(tmp_path):
    """Catalog activation and ordinary writes share DuckDB name lifetimes."""
    digest = install(tmp_path)
    plan = graph("functions", digest, ("mean", "mean", MINUTE, ["probe"]))
    with Engine.open(tmp_path / "retired", module_paths=[tmp_path]) as engine:
        engine.write("src", "seed", rows(("probe", 10, 21.0)))
        old = built(engine, engine.activate("deploy", plan))
        ended = engine.publish_catalog("withdraw", b'{"v":2}', graph("functions", digest))
        claim = engine.write("src", "claim", rows(("mean", 20, 42.0)))
        gap = engine.snapshot(after=ended, derived=False)
        with pytest.raises(NotFound):
            gap.describe(["mean"])
        assert table(gap.read(["mean"])).num_rows == 0
        now = engine.snapshot(after=claim)
        assert now.describe(["mean"])[0]["kind"] == "source"
        assert now.changed_since(old.epoch, ["mean"]) == {"mean": [(None, None)]}
        assert table(now.versions(["mean"]))["number"].to_pylist() == [42.0]
        assert value(old, "mean") == 21.0


def test_retired_source_starts_again_and_stale_retirement_is_refused(tmp_path):
    """A retirement names the ID it means: the name restarts empty, an
    earlier snapshot keeps the old readings, and a request naming the old ID
    cannot end the new stream."""
    digest = install(tmp_path)
    with Engine.open(tmp_path / "sources", module_paths=[tmp_path]) as engine:
        first = engine.snapshot(after=engine.write("src", "seed", rows(("probe", 10, 21.0))))
        old = first.describe(["probe"])[0]["id"]
        assert isinstance(old, int)
        receipt = engine.retire("retire", {"probe": old})
        assert engine.retire("retire", {"probe": old}) == receipt
        gap = engine.snapshot(after=receipt, derived=False)
        with pytest.raises(NotFound):
            gap.describe(["probe"])
        assert table(gap.read(["probe"])).num_rows == 0
        assert value(first, "probe") == 21.0
        again = engine.snapshot(after=engine.write("src", "again", rows(("probe", 20, 5.0))))
        assert again.describe(["probe"])[0]["id"] > old
        assert table(again.read(["probe"]))["number"].to_pylist() == [5.0]
        with pytest.raises(Refused, match="not stream"):
            engine.retire("stale", {"probe": old})
        plan = graph("functions", digest, ("mean", "mean", MINUTE, ["probe"]))
        built(engine, engine.activate("deploy", plan))
        with pytest.raises(Refused, match="output of mean"):
            engine.retire("output", {"mean": engine.snapshot().describe(["mean"])[0]["id"]})
        with pytest.raises(Refused, match="bound by"):
            engine.retire("bound", {"probe": again.describe(["probe"])[0]["id"]})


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
        mean, alarm = preview["instances"][("mean", "a")], preview["instances"][("alarm", "a")]
        assert (mean["change"], mean["reasons"], mean["input_rows"]) == ("new", [], 2)
        # One minute bucket holds both readings; nothing is retracted.
        assert (mean["calculate"], mean["retract"]) == ([(0, MINUTE)], [])
        # The alarm's own work waits on the mean's output, which it names.
        assert alarm["may_change"] and alarm["affected_by"] == [("mean", "a")]
        assert (alarm["windows"], alarm["calculate"]) == (0, [])
        # The mean has no output stored yet, so no extent can count the
        # alarm's windows: its potential work is uncertain.
        assert alarm["potential"]["uncertain"] and alarm["potential"]["windows"] == 0
        assert (mean["earliest"], mean["sequential"]) == (0, False)
        assert engine.status() == before
        activated = engine.activate("deploy", json.dumps(plan))
        initial = built(engine, activated)
        assert (value(initial, "mean"), value(initial, "alarm")) == (21, 0)
        assert initial.plan()["instances"][0]["key"] == "a"
        assert len(initial.plan_versions()["templates"]) == 2
        assert initial.behind() == {}
        history = initial.plan_versions(template="mean")
        assert not any(initial.plan_versions(template="mean", through=0).values())
        assert not any(initial.plan_versions(template="not'present").values())
        with pytest.raises(Refused):
            initial.plan_versions(template="mean", through=initial.epoch + 1)
        assert [row["id"] for row in history["templates"]] == ["mean"]
        for table_name in ("instances", "bindings"):
            assert {row["template"] for row in history[table_name]} == {"mean"}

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

        (described,) = final.describe(["mean"])
        assert isinstance(described.pop("id"), int)
        assert described == {"stream": "mean", "kind": "derived", "instance": ("mean", "a"), "behind": None}
        # Each request's source epoch comes before the pass that reflects it;
        # the activation's pass is followed by the build pass.
        receipts = [seed, activated, late, corrected]
        assert engine.epochs_of(receipts) == [
            engine.snapshot(after=r, derived=False).epoch for r in receipts
        ]
        assert [s.epoch - 1 for s in (base, second, final)] == engine.epochs_of([seed, late, corrected])
        assert initial.epoch - 2 == engine.epochs_of([activated])[0]
        assert engine.epochs(initial.epoch - 1, 1)[0]["report"]["pass"] == "build"
        assert [r["epoch"] for r in engine.epochs(second.epoch, 2)] == [final.epoch - 1, final.epoch]


def test_snapshot_after_waits_for_the_cursor_unless_derived_is_false(tmp_path):
    digest = install(tmp_path)
    plan = graph("functions", digest, ("mean", "mean", MINUTE, ["probe1"]))
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        engine.write("probe", "initial", rows(("probe1", 10 * SECOND, 20)))
        initial = built(engine, engine.activate("deploy", json.dumps(plan)))
        assert value(initial, "mean") == 20
        late = engine.write("probe", "late", rows(("probe1", 50 * SECOND, 24)))
        # The source epoch that applied the write: its derived streams may
        # lag it, and its cursor is before it.
        applied = engine.snapshot(after=late, derived=False)
        assert applied.epoch == engine.epochs_of([late])[0]
        assert applied.evaluated < applied.epoch
        assert table(applied.read(["probe1"]))["number"].to_pylist() == [20, 24]
        # The pass's epoch, whose cursor has reached it.
        evaluated = engine.snapshot(after=late)
        assert evaluated.epoch > applied.epoch
        assert evaluated.evaluated >= applied.epoch
        assert value(evaluated, "mean") == 22
        assert engine.status()["evaluated"] >= applied.epoch
        assert engine.status()["evaluator_fault"] is None
        records = engine.epochs(applied.epoch - 1, 64)
        assert records[0]["evaluated"] == applied.evaluated
        assert any(r["evaluated"] >= applied.epoch for r in records[1:])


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
        assert engine.prune(final.epoch) == final.evaluated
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
        built(engine, engine.activate("deploy", configured))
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
        built(engine, engine.activate("deploy", configured))
        receipt = engine.write("probe", "initial", rows(("src", 2, 20)))
        assert value(engine.snapshot(after=receipt), "offset") == 22
        import sys
        assert "sensor_fixture" not in sys.modules


def test_python_function_with_own_output_repairs_later_windows(tmp_path):
    digest = install(tmp_path)
    plan = graph("functions", digest, ("total", "total", None, ["src"]))
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        built(engine, engine.activate("deploy", plan))
        seed = engine.write("probe", "initial", rows(("src", 1, 2), ("src", 2, 3), ("src", 3, 4)))
        assert table(engine.snapshot(after=seed).read(["total"]))["number"].to_pylist() == [2, 5, 9]
        correct = engine.write("probe", "correct", rows(("src", 1, 20), ("src", 2, None)))
        assert table(engine.snapshot(after=correct).read(["total"]))["number"].to_pylist() == [20, 24]


def test_activity_bounds_select_windows_and_round_trip(tmp_path):
    digest = install(tmp_path)
    plan = graph("functions", digest, ("total", "total", None, ["src"]))
    plan["instances"][0]["active_from"] = 3
    with Engine.open(tmp_path / "data", module_paths=[tmp_path]) as engine:
        engine.write("probe", "seed", rows(*(("src", t, t) for t in range(1, 7))))
        snapshot = built(engine, engine.activate("deploy", plan))
        # The running total starts from nothing at its first eligible window.
        assert table(snapshot.read(["total"]))["number"].to_pylist() == [3, 7, 12, 18]
        assert snapshot.plan()["instances"][0]["active_from"] == 3
        assert "active_until" not in snapshot.plan()["instances"][0]

        narrower = json.loads(json.dumps(plan))
        narrower["instances"][0]["active_until"] = 5
        preview = engine.preview(narrower)["instances"][("total", "a")]
        assert (preview["change"], preview["reasons"]) == ("rebound", ["activity_changed"])
        assert preview["output_rows"] == 2
        # The totals at 5 and 6 are retracted, and nothing is calculated.
        assert (preview["retract"], preview["calculate"]) == ([(5, 7)], [])
        snapshot = built(engine, engine.activate("narrow", narrower))
        assert table(snapshot.read(["total"]))["number"].to_pylist() == [3, 7]

        empty = json.loads(json.dumps(narrower))
        empty["instances"][0]["active_until"] = 3
        with pytest.raises(Exception, match="active_until must be after active_from"):
            engine.activate("empty", empty)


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
        with pytest.raises(Refused, match="after"):
            engine.snapshot(built=True)
        with pytest.raises(Refused, match="derived"):
            engine.snapshot(after=receipt, derived=False, built=True)
        with pytest.raises(Timeout):
            engine.snapshot(after=receipt, built=True, timeout=0)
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
        # Gate a live pass. If the initial build takes in the first write,
        # its evaluated snapshot can still show an empty, backfilling output.
        built(engine, engine.activate("deploy", plan))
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
        # The close gave up the pass over the first write; the pass that
        # computes it again may take in the pending write too.
        prior = engine.snapshot(after=first)
        assert table(prior.read(["out"]))["number"].to_pylist()[0] == 1.0
        later = engine.snapshot(after=pending)
        assert later.epoch >= prior.epoch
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
        assert value(built(engine, receipt), "mean") == 21.0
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
            """The epoch of the pass over write `n`, and the cursor there."""
            receipt = engine.write("probe", f"w{n}", rows(("a", 10, float(n))))
            snapshot = engine.snapshot(after=receipt)
            return snapshot.epoch, snapshot.evaluated

        # Retention follows the cursor, one epoch behind the pass.
        first, cursor = publish(1)
        eventually(lambda: engine.status()["retention"] == cursor)
        pinned = engine.snapshot()
        assert pinned.epoch == first
        for n in (2, 3):
            publish(n)
        assert engine.status()["retention"] == first
        assert value(pinned, "a") == 1.0
        del pinned
        _, latest = publish(4)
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
        # The timeout below needs the live pass over the write to be held.
        built(engine, engine.activate("deploy", plan))
        engine.write("probe", "first", rows(("src", 1, 1.0)))
        eventually(started.exists)
        engine.write("probe", "pending", rows(("src", 2, 2.0)))
        assert engine.close(timeout=0.1) is False
        # Still stopping: requests are refused, but the engine reports.
        with pytest.raises(Closed):
            engine.write("probe", "late", rows(("src", 3, 3.0)))
        # The writes are published; the pass over the first is held.
        eventually(lambda: engine.status()["pending"] == 0)
        status = engine.status()
        assert status["evaluated"] < status["published"]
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


def test_status_reports_the_pass_being_evaluated(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    with Engine.open(tmp_path / "progress.duckdb", module_paths=[tmp_path]) as engine:
        assert engine.status()["evaluating"] is None
        built(engine, engine.activate("deploy", plan))
        # The build pass that found nothing to build may still be closing.
        eventually(lambda: engine.status()["evaluating"] is None)
        receipt = engine.write("probe", "slow", rows(("src", 1, 7.0)))
        eventually(started.exists)
        # The live pass over the write, held in its function: it evaluates
        # from the cursor through the write's source epoch.
        status = engine.status()
        evaluating = status["evaluating"]
        assert evaluating is not None
        assert evaluating["kind"] == "live"
        assert evaluating["after"] == status["evaluated"]
        assert evaluating["through"] == engine.epochs_of([receipt])[0] == status["published"]
        assert evaluating["epoch"] == status["published"] + 1
        assert evaluating["phase"] in ("evaluating", "publishing")
        assert evaluating["instances_total"] == 1
        assert evaluating["instances_done"] <= evaluating["instances_total"]
        assert set(evaluating) == {
            "kind", "after", "through", "epoch", "phase", "instances_total",
            "instances_done", "windows_done", "output_rows", "rows",
            "differences",
        }
        release.touch()
        snap = engine.snapshot(after=receipt)
        assert value(snap, "out") == 7.0
        eventually(lambda: engine.status()["evaluating"] is None)


def test_describe_reports_an_activation_the_evaluator_has_not_reached(tmp_path):
    plan, started, release = gated_plan(tmp_path)
    digest = plan["templates"][0]["definition"]["function"]["digest"]
    with Engine.open(tmp_path / "activating.duckdb", module_paths=[tmp_path]) as engine:
        try:
            built(engine, engine.activate("deploy", plan))
            # A live pass held in its function keeps the cursor behind the
            # activation that follows.
            engine.write("probe", "held", rows(("src", 1, 7.0)))
            eventually(started.exists)
            more = graph(
                "functions", digest,
                ("out", "gated", None, ["src"]), ("mean", "mean", None, ["src"]),
            )
            receipt = engine.activate("more", more)
            applied = engine.snapshot(after=receipt, derived=False)
            assert applied.evaluated < applied.epoch
            [described] = applied.describe(["mean"])
            assert described["behind"]["reason"] == "activating"
            assert described["behind"]["frontier"] is None
            release.touch()
            done = engine.snapshot(after=receipt, built=True)
            assert done.describe(["mean"])[0]["behind"] is None
            assert value(done, "mean") == 7.0
        finally:
            release.touch()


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
        snap = built(engine, receipt)
        for i in range(4):
            out = table(snap.read([f"s{i}-clean"]))
            assert out.num_rows == 13  # 11 normal + FAULT + CAL (100.0 dropped)
            assert 100.0 not in out["number"].to_pylist()
            assert [x for x in out["text"].to_pylist() if x is not None] == ["FAULT", "CAL"]


@pytest.mark.parametrize("name", ["spill_limit", "staging_reserve"])
def test_duckdb_disk_limits(tmp_path, name):
    """Reject invalid sizes before opening the directory or starting workers."""
    path = tmp_path / name
    for bad in (0, -1, "", "8XB", True, 2**64):
        with pytest.raises(Refused, match=name):
            Engine.open(path, workers=1, **{name: bad})
        assert not path.exists()
    for size in ("64MiB", 64 << 20):
        with Engine.open(path, workers=1, **{name: size}) as engine:
            engine.flush()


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




def test_pass_rows_option(tmp_path):
    with pytest.raises(Refused, match="pass_rows"):
        Engine.open(tmp_path / "bad.duckdb", workers=1, pass_rows=0)
    with Engine.open(tmp_path / "rows.duckdb", workers=1, pass_rows=1_000) as engine:
        snapshot = engine.snapshot(after=engine.write("src", "w1", rows(("s0", 1, 1.0))))
        # Each pass's note says how many rows it read, which the budget
        # bounds, and how many differences it wrote, which it does not.
        report = engine.epochs(snapshot.epoch - 1, 1)[0]["report"]
        assert report["pass"] == "live"
        assert report["rows"] == 0
        assert report["differences"] == 0


def test_directory_upkeep_and_flush(tmp_path):
    """A bulk import seals, accepts corrections, and keeps old snapshots."""
    path = tmp_path / "plant"
    options = dict(partition_interval=60, stream_groups=2, seal_after=0,
                   change_log_rows=2, settlement_rows=1, retention=None)
    with Engine.open(path, **options) as engine:
        receipt = engine.write("probe", "bulk", rows(("a", 1, 1.), ("a", 2, 2.), ("b", 1, 3.)))
        first = engine.snapshot(after=receipt)
        eventually(lambda: engine.status()["sealed_files"] == 2)
        before = engine.status()
        assert before["settled"] == before["eligible"] == before["published"]
        assert before["change_log"] == 0
        assert before["upkeep_fault"] is None
        receipt = engine.write("probe", "correction", rows(("a", 1, 5.)))
        second = engine.snapshot(after=receipt)
        engine.flush()
        after = engine.status()
        assert after["settled"] == second.epoch
        assert after["generation"] > before["generation"]
        assert after["change_log"] == 0
        assert table(first.read(["a"]))["number"].to_pylist() == [1., 2.]
        assert table(second.read(["a"]))["number"].to_pylist() == [5., 2.]
        assert len(list((path / "segments/sources").glob("*.parquet"))) == 2
        del first, second
    with Engine.open(path, **options) as engine:
        assert engine.status()["settled"] == after["settled"]
        assert table(engine.snapshot().read(["a"]))["number"].to_pylist() == [5., 2.]


def test_import_lifecycle_and_output_accounting(tmp_path):
    """Flush during a pause, resume, then correct an already sealed group."""
    path = tmp_path / "history"
    minute = 60_000_000_000
    options = dict(partition_interval=60, stream_groups=1, seal_after=0,
                   settlement_rows=1, retention=None)
    with Engine.open(path, **options) as engine:
        with pytest.raises(Refused):
            engine.begin_import("unknown", 0, minute)
        engine.begin_import("source", 0, 2 * minute)
        receipt = engine.write("sender", "first", rows(("a", 1, 1.), ("a", minute, 2.)))
        engine.snapshot(after=receipt)
        engine.flush()
        status = engine.status()
        assert status["change_log"] == status["sealed_files"] == 0
        assert status["upkeep"]["settled_rows"] == 2
        assert status["upkeep"]["parquet_rows"] == 0
        engine.advance_import("source", minute)
        engine.flush()
        assert engine.status()["upkeep"]["parquet_rows"] == 1
    with Engine.open(path, **options) as engine:
        assert engine.pending_import("source") == (minute, 2 * minute)
        assert engine.pending_import("derived") is None
        assert engine.status()["upkeep"]["parquet_rows"] == 0
        before = engine.snapshot()
        engine.advance_import("source", 2 * minute)
        engine.flush()
        assert engine.pending_import("source") is None
        # Completing the import seals the second minute. Correcting the
        # first minute below writes a separate file in a second swap.
        first_swap = engine.status()["upkeep"]
        assert first_swap["parquet_bytes"] == first_swap["max_swap_bytes"] > 0
        receipt = engine.write("sender", "correct", rows(("a", 1, 3.)))
        current = engine.snapshot(after=receipt)
        engine.flush()
        stats = engine.status()["upkeep"]
        assert stats["settled_rows"] == stats["max_group_rows"] == 1
        assert stats["parquet_rows"] == 2
        assert stats["max_cut_rows"] == 1
        correction_bytes = stats["parquet_bytes"] - first_swap["parquet_bytes"]
        assert correction_bytes > 0
        assert stats["max_swap_bytes"] == max(first_swap["parquet_bytes"], correction_bytes)
        assert stats["settle_ns"] > 0 and stats["cuts"] >= 1
        assert stats["swap_hold_ns"] >= stats["max_swap_hold_ns"] > 0
        assert stats["swaps"] >= 2
        assert table(before.read(["a"]))["number"].to_pylist() == [1., 2.]
        assert table(current.read(["a"]))["number"].to_pylist() == [3., 2.]


def test_directory_policy_validation(tmp_path):
    """Reject invalid spans, durations and row budgets before creating the directory."""
    path = tmp_path / "invalid"
    for key, value in [
        ("partition_interval", 0), ("seal_after", -1), ("retention", float("inf")),
        ("change_log_rows", 0), ("settlement_rows", 0), ("settlement_rows", 1 << 63),
        ("stream_groups", 0), ("max_request_bytes", 0),
    ]:
        with pytest.raises(Refused):
            Engine.open(path, **{key: value})
        assert not path.exists()


def test_offline_repack_preserves_retained_snapshots_and_measures_files(tmp_path):
    """Repack discovers the interval under the owner lock and never cuts over."""
    source = tmp_path / "original"
    target = tmp_path / "copy"
    policy = dict(partition_interval=60, seal_after=0, retention=None)
    with Engine.open(source, **policy) as engine:
        old = engine.snapshot(after=engine.write("s", "first", rows(("a", 1, 7.0))))
        engine.flush()
        new = engine.snapshot(after=engine.write("s", "change", rows(("a", 1, 9.0))))
        engine.flush()
        with pytest.raises(Refused):
            Engine.repack(source, target)
        before, after = old.epoch, new.epoch
        del new
    with pytest.raises(Refused):
        Engine.repack(source, target)
    assert not target.exists()
    del old
    with pytest.raises(Refused):
        Engine.repack(source, target, memory_limit=-1)
    report = Engine.repack(source, target, memory_limit="512MiB")
    assert report["epoch"] == after
    for key, directory in (("before", source), ("after", target)):
        size = report[key]
        assert size["catalog_bytes"] == (directory / "catalog.duckdb").stat().st_size
        assert size["segment_bytes"] > 0
        assert size["file_bytes"] == sum(p.stat().st_size for p in directory.rglob("*") if p.is_file())
        assert size["on_disk_bytes"] > 0
        assert size["used_bytes"] > 0 and size["reusable_bytes"] >= 0
        with Engine.open(directory, **policy) as engine:
            assert value(engine.snapshot(before), "a") == 7.0
            assert value(engine.snapshot(after), "a") == 9.0


SHIFTED = FUNCTIONS + '''
import pathlib

def shifted(frame, ctx):
    shift = float((pathlib.Path(__file__).parent / "shift.txt").read_text())
    return emit(ctx, frame["value"].sum() + shift)
'''


def test_recompute_previews_waits_and_reports_by_request_id(tmp_path):
    (tmp_path / "shift.txt").write_text("0")
    digest = install(tmp_path, SHIFTED)
    step = 10 * SECOND
    plan = graph("functions", digest, ("shifted", "shifted", step, ["src"]))
    instance = ("shifted", "a")
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        engine.write("probe", "seed", rows(*(("src", t * SECOND, 1) for t in range(60))))
        built(engine, engine.activate("deploy", plan))
        # The function's code changed outside the plan.
        (tmp_path / "shift.txt").write_text("5")
        wanted = [(10 * SECOND, 30 * SECOND)]
        whole = engine.preview_recompute([instance], wanted)
        assert whole["downstream"] == {}
        preview = whole["instances"][instance]
        assert preview["effective"] == wanted
        assert preview["reevaluated"] == wanted
        assert (preview["windows"], preview["skipped"], preview["sequential"]) == (2, None, False)
        assert preview["output_rows"] == 2
        assert preview["earliest"] == wanted[0][0]
        assert preview["potential"] == {
            "anchors": [],
            "windows": 0,
            "input_rows": 0,
            "uncertain": False,
        }
        with pytest.raises(Refused, match="leave ranges out"):
            engine.recompute("r0", [instance], [])
        with pytest.raises(Refused):
            engine.recompute("r0", [instance], [(5, 5)])
        engine.recompute("r1", [instance], wanted)
        status = engine.wait_recomputation("r1", timeout=10)
        assert status["state"] == "complete"
        one = status["instances"][instance]
        assert (one["state"], one["completed"], one["remaining"]) == ("complete", wanted, [])
        assert one["windows"] == {"evaluated": 2, "remaining": 0}
        numbers = table(engine.snapshot().read(["shifted"]))["number"].to_pylist()
        assert numbers == [10, 15, 15, 10, 10, 10]
        assert engine.recomputation("r1")["sequence"] == status["sequence"]
        with pytest.raises(NotFound):
            engine.recomputation("never")


def test_pause_holds_a_template_until_resumed(tmp_path):
    (tmp_path / "shift.txt").write_text("0")
    digest = install(tmp_path, SHIFTED)
    step = 10 * SECOND
    plan = graph("functions", digest, ("shifted", "shifted", step, ["src"]))
    with Engine.open(tmp_path / "data.duckdb", module_paths=[tmp_path]) as engine:
        engine.write("probe", "seed", rows(*(("src", t * SECOND, 1) for t in range(30))))
        built(engine, engine.activate("deploy", plan))
        with pytest.raises(Refused, match="missing"):
            engine.pause("p0", "missing")
        receipt = engine.pause("p1", "shifted")
        epoch = engine.snapshot(after=receipt, derived=False).epoch
        assert engine.wait_paused("shifted", timeout=10) == {"since": epoch, "state": "paused"}
        assert engine.pauses() == {"shifted": {"since": epoch, "state": "paused"}}
        # Writes are accepted; nothing is evaluated.
        written = engine.write("probe", "more", rows(("src", 5 * SECOND, 3)))
        engine.snapshot(after=written)
        numbers = table(engine.snapshot().read(["shifted"]))["number"].to_pylist()
        assert numbers == [10, 10, 10]
        (found,) = engine.snapshot().describe(["shifted"])
        assert (found["behind"]["reason"], found["behind"]["since"]) == ("paused", epoch)
        assert engine.snapshot().behind() == {found["instance"]: found["behind"]}
        built(engine, engine.resume("r1", "shifted"))
        assert engine.pauses() == {}
        with pytest.raises(NotFound):
            engine.wait_paused("shifted", timeout=0)
        numbers = table(engine.snapshot().read(["shifted"]))["number"].to_pylist()
        assert numbers == [12, 10, 10]
