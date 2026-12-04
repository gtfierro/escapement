"""A generic Escapement worker: it runs any function the pool sends it.

The pool and the worker speak over stdin and stdout. Each message is a
little-endian u32 length, a JSON header of that length, and the payloads
whose lengths the header lists under "payloads". Tables are Arrow IPC
streams. What the messages mean is in crates/exec/src/wire.rs.

The worker imports only the standard library, pyarrow and polars. It keeps
the protocol on private descriptors before importing anything, so that a
print, a native library writing to descriptor 1, or a subprocess cannot
write into it: descriptors 1 and 2 go to the pipe the pool reads as the
worker's log.
"""

import os
import sys

if _memory := os.environ.pop("ESCAPEMENT_WORKER_MEMORY", None):
    import resource

    resource.setrlimit(resource.RLIMIT_AS, (int(_memory), int(_memory)))

# The protocol's descriptors are duplicates, which subprocesses do not
# inherit. Descriptor 0 becomes /dev/null and descriptor 1 the log.
_in = os.fdopen(os.dup(0), "rb")
_out = os.fdopen(os.dup(1), "wb")
_null = os.open(os.devnull, os.O_RDONLY)
os.dup2(_null, 0)
os.close(_null)
os.dup2(2, 1)
sys.stdin = open(os.devnull)

# Python puts this script's directory first on the path; modules are found
# on the environment's path alone.
if sys.path and os.path.abspath(sys.path[0] or ".") == os.path.dirname(os.path.abspath(__file__)):
    del sys.path[0]

import copy
import importlib
import importlib.machinery
import importlib.util
import json
import math
import struct
import traceback
from bisect import bisect_left
from datetime import datetime, timedelta, timezone

import polars as pl
import pyarrow as pa

PROTOCOL = 1
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
TIME = pl.Datetime("ns", "UTC")
OUTPUT = pa.schema([
    ("instance", pa.string()), ("port", pa.string()), ("time", pa.int64()),
    ("value", pa.float64()), ("text", pa.string()),
])
MAX_MESSAGE = 8000


def receive():
    head = _in.read(4)
    if not head:
        return None
    if len(head) < 4:
        raise EOFError("a truncated message")
    (length,) = struct.unpack("<I", head)
    header = json.loads(_in.read(length))
    payloads = [_in.read(n) for n in header.get("payloads", [])]
    return header, payloads


def send(header, payloads=()):
    header["payloads"] = [len(p) for p in payloads]
    text = json.dumps(header, separators=(",", ":")).encode()
    _out.write(struct.pack("<I", len(text)))
    _out.write(text)
    for payload in payloads:
        _out.write(payload)
    _out.flush()


def table(payload):
    return pa.ipc.open_stream(payload).read_all()


def ipc(t):
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, t.schema) as writer:
        writer.write_table(t)
    return sink.getvalue().to_pybytes()


def dt(ns):
    """A time as a datetime in UTC, rounded down to the microsecond."""
    return None if ns is None else EPOCH + timedelta(microseconds=ns // 1000)


def q(s):
    return json.dumps(s)


def excerpt(text):
    return text if len(text) <= MAX_MESSAGE else "..." + text[-MAX_MESSAGE:]


# Modules: the versions the pool sent, by module name, and what loading
# each gave. One version per module.
versions = {}
loaded = {}
contexts = {}


def load(name, digest):
    """Run the bytes the pool sent for `name` at `digest`.

    Use the supplied filename for `__file__` and tracebacks, and register
    the module under its own name for relative imports and pickling.
    """
    version = versions.get(name)
    if version is None or version["digest"] != digest:
        raise RuntimeError(f"the pool did not send {name} at {digest}")
    if name in loaded:
        return loaded[name]
    parent, _, child = name.rpartition(".")
    parent_module = None
    if parent:
        parent_module = (load(parent, versions[parent]["digest"]) if parent in versions
                         else importlib.import_module(parent))
    file = version["file"]
    # The pool already supplied source, so the filename can be a virtual label.
    loader = importlib.machinery.SourceFileLoader(name, file)
    spec = importlib.machinery.ModuleSpec(name, loader, origin=file, is_package=version["package"])
    spec.has_location = True
    if spec.submodule_search_locations is not None:
        spec.submodule_search_locations.append(os.path.dirname(file))
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        exec(compile(version["source"], file, "exec"), module.__dict__)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    if parent_module is not None:
        setattr(parent_module, child, module)
    loaded[name] = module
    return module


class Invalid(Exception):
    pass


def output_columns(port, frame):
    """A returned frame's rows as lists: times in nanoseconds, values and texts."""
    if not isinstance(frame, pl.DataFrame):
        raise Invalid(f"port {q(port)}: returned a {type(frame).__name__}, not a Polars DataFrame")
    allowed = ("time", "value", "text")
    for c in frame.columns:
        if c not in allowed:
            raise Invalid(f"port {q(port)}: column {q(c)} is not one of {', '.join(allowed)}")
    for c in allowed[:-1]:
        if c not in frame.columns:
            raise Invalid(f"port {q(port)}: no column {q(c)}")
    schema = frame.schema
    t = schema["time"]
    if t != pl.Null and not (isinstance(t, pl.Datetime) and t.time_zone is not None):
        raise Invalid(f"port {q(port)}: column \"time\" must be a Datetime with a time zone, not {t}")
    for c, dtype in (("value", pl.Float64), ("text", pl.String)):
        if c in schema and schema[c] not in (dtype, pl.Null):
            raise Invalid(f"port {q(port)}: column {q(c)} must be {dtype}, not {schema[c]}")
    n = frame.height
    if n == 0:
        return (), (), ()
    if t == pl.Null:
        times = [None] * n
    elif t.time_unit == "ns":
        times = frame["time"].to_physical().to_list()
    else:
        times = frame["time"].dt.epoch("ns").to_list()
    values = frame["value"].to_list()
    texts = frame["text"].to_list() if "text" in schema else [None] * n
    return times, values, texts


def check_rows(rows, start, end):
    """Refuses rows (port, time, value, text) unless each has a time in
    `[start, end)`, exactly one of value and text, a finite number, and no
    port has two rows at one time."""
    seen = set()
    for port, t, v, text in rows:
        if t is None:
            raise Invalid(f"port {q(port)}: a row has no time")
        if (v is None) == (text is None):
            raise Invalid(f"port {q(port)} at {t}: needs exactly one of value and text")
        if v is not None and not math.isfinite(v):
            raise Invalid(f"port {q(port)} at {t}: {v} is not finite")
        if (start is not None and t < start) or (end is not None and t >= end):
            raise Invalid(f"port {q(port)} at {t}: the time lies outside the body of every window evaluated")
        if (port, t) in seen:
            raise Invalid(f"port {q(port)} at {t}: two rows at one time")
        seen.add((port, t))


def check_ports(result, ports):
    if not isinstance(result, dict):
        raise Invalid(f"returned a {type(result).__name__}, not a dict of frames by port")
    if len(result) != len(ports) or any(port not in result for port in ports):
        for port in sorted(result, key=str):
            if port not in ports:
                raise Invalid(f"returned port {q(port)}, which is not declared")
        for port in ports:
            if port not in result:
                raise Invalid(f"did not return port {q(port)}; return an empty frame to retract it")


def window_output(result, ports, start, end):
    """The checked rows (port, time, value, text) one window returned."""
    check_ports(result, ports)
    rows = []
    for port in ports:
        times, values, texts = output_columns(port, result[port])
        if times:
            rows.extend(zip([port] * len(times), times, values, texts))
    if rows:
        check_rows(rows, start, end)
    return rows


def batch_output_table(result, ports, windows_meta):
    """Validate a batch function's `{port: DataFrame}` result in vectorized
    Polars and return a sorted PyArrow table matching `OUTPUT`.

    Each port frame must hold columns `window`, `time`, `value`, and
    optionally `text`. Raises `Invalid` if any row or schema breaks the
    output contract, so the caller can fall back to per-window evaluation to
    isolate the exact failing `(instance, anchor)`.
    """
    check_ports(result, ports)
    n_windows = windows_meta.height
    allowed = ("window", "time", "value", "text")
    frames = []
    for port in ports:
        frame = result[port]
        if not isinstance(frame, pl.DataFrame):
            raise Invalid(f"port {q(port)}: returned a {type(frame).__name__}, not a Polars DataFrame")
        for c in frame.columns:
            if c not in allowed:
                raise Invalid(f"port {q(port)}: column {q(c)} is not one of {', '.join(allowed)}")
        for c in ("window", "time", "value"):
            if c not in frame.columns:
                raise Invalid(f"port {q(port)}: no column {q(c)}")
        schema = frame.schema
        w_type = schema["window"]
        if w_type != pl.Null and not w_type.is_integer():
            raise Invalid(f"port {q(port)}: column \"window\" must be an integer, not {w_type}")
        t_type = schema["time"]
        if t_type != pl.Null and not (isinstance(t_type, pl.Datetime) and t_type.time_zone is not None):
            raise Invalid(f"port {q(port)}: column \"time\" must be a Datetime with a time zone, not {t_type}")
        for c, dtype in (("value", pl.Float64), ("text", pl.String)):
            if c in schema and schema[c] not in (dtype, pl.Null):
                raise Invalid(f"port {q(port)}: column {q(c)} must be {dtype}, not {schema[c]}")
        if frame.height == 0:
            continue
        if w_type == pl.Null or t_type == pl.Null:
            raise Invalid(f"port {q(port)}: a row has a null window or time")
        w_i64 = frame["window"].cast(pl.Int64)
        if w_i64.null_count() > 0 or ((w_i64 < 0) | (w_i64 >= n_windows)).any():
            raise Invalid(f"port {q(port)}: window index out of range")
        time_expr = (
            pl.col("time").to_physical()
            if t_type.time_unit == "ns"
            else pl.col("time").dt.epoch("ns")
        )
        val_expr = pl.col("value").cast(pl.Float64)
        txt_expr = pl.col("text").cast(pl.String) if "text" in schema else pl.lit(None, dtype=pl.String)
        joined = (
            frame.select(
                pl.col("window").cast(pl.UInt32).alias("window"),
                time_expr.alias("__time_ns"),
                val_expr.alias("__value"),
                txt_expr.alias("__text"),
            )
            .join(windows_meta, on="window", how="left")
        )
        bad = joined.select(
            (
                pl.col("__time_ns").is_null()
                | (pl.col("body_start_ns").is_not_null() & (pl.col("__time_ns") < pl.col("body_start_ns")))
                | (pl.col("body_end_ns").is_not_null() & (pl.col("__time_ns") >= pl.col("body_end_ns")))
                | (pl.col("__value").is_null() == pl.col("__text").is_null())
                | pl.col("__value").is_infinite().fill_null(False)
                | pl.col("__value").is_nan().fill_null(False)
            ).any()
        ).item()
        if bad:
            raise Invalid(f"port {q(port)}: batch output failed row validation")
        frames.append(
            joined.select(
                pl.col("instance"),
                pl.lit(port, dtype=pl.String).alias("port"),
                pl.col("__time_ns").alias("time"),
                pl.col("__value").alias("value"),
                pl.col("__text").alias("text"),
            )
        )
    if not frames:
        return pa.table([pa.array([], type=f.type) for f in OUTPUT], schema=OUTPUT)
    out_df = (pl.concat(frames) if len(frames) > 1 else frames[0]).sort(["instance", "port", "time"])
    if out_df.height > 1:
        dup = out_df.select(
            (
                (pl.col("instance") == pl.col("instance").shift(1))
                & (pl.col("port") == pl.col("port").shift(1))
                & (pl.col("time") == pl.col("time").shift(1))
            ).any()
        ).item()
        if dup:
            raise Invalid("batch output has two rows for one port at the same time")
    return out_df.to_arrow().cast(OUTPUT)


def failure(kind, message):
    return {"kind": kind, "message": message}


def kept(old, new):
    """`old` if it equals `new`, numbers by ==, as storage keeps a stored
    value that a write equals; `new` otherwise. Each is (number, text)."""
    return old if old == new else new


def raised(e):
    return excerpt("".join(traceback.format_exception(e)))


def instance_parameters(context, instance):
    """A fresh copy of `instance`'s parameter dict from either the slim worker
    context (`parameters`) or the full context (`instances`)."""
    if "parameters" in context:
        params = context["parameters"].get(instance)
    else:
        params = context["instances"][instance]["parameters"]
    return copy.deepcopy(params) if params else {}


class Run:
    def __init__(self, context, payloads):
        self.context = context
        self.ports = sorted(context["definition"]["ports"])
        self._windows_t, self._inputs_t, self._rows_t, self._stored_t = (table(p) for p in payloads)
        self.has_own = self._inputs_t.column("port").null_count < self._inputs_t.num_rows
        self._prepared_per_window = False
        self.windows = None
        self.inputs = None
        self.rows = None
        self.stored = None
        self.by_instance = None

    def _prepare_per_window(self):
        """Materialize per-window Python lists and Polars rows on first use."""
        if self._prepared_per_window:
            return
        self._prepared_per_window = True
        windows, inputs, rows, stored = self._windows_t, self._inputs_t, self._rows_t, self._stored_t
        self.windows = {c: windows.column(c).to_pylist() for c in windows.column_names}
        self.inputs = {c: inputs.column(c).to_pylist() for c in inputs.column_names}
        self.rows = (
            pl.from_arrow(rows)
            .drop("window")
            .with_columns(pl.col("time").cast(TIME))
        )
        self.stored = {}
        for i, p, t, v, x in zip(*(stored.column(c).to_pylist() for c in
                                   ("instance", "port", "time", "value", "text"))):
            times, values = self.stored.setdefault((i, p), ([], []))
            times.append(t)
            values.append((v, x))
        for times, values in self.stored.values():
            order = sorted(range(len(times)), key=times.__getitem__)
            times[:] = [times[k] for k in order]
            values[:] = [values[k] for k in order]
        self.by_instance = {}
        for w, instance in enumerate(self.windows["instance"]):
            self.by_instance.setdefault(instance, []).append(w)

    def input(self, j):
        c = self.inputs
        rs, re = c["reads_start"][j], c["reads_end"][j]
        cs, ce = c["covers_start"][j], c["covers_end"][j]
        d = {"role": c["role"][j], "stream": c["stream"][j], "context": c["context"][j],
             "reads": [dt(rs), dt(re)], "reads_ns": [rs, re],
             "covers": [dt(cs), dt(ce)], "covers_ns": [cs, ce]}
        if c["port"][j] is not None:
            d["port"] = c["port"][j]
        return d

    def call_context(self, w):
        c = self.windows
        instance = c["instance"][w]
        anchor, start, end = c["anchor"][w], c["body_start"][w], c["body_end"][w]
        return {
            "template": self.context["template"], "instance": instance,
            "parameters": instance_parameters(self.context, instance),
            "anchor": dt(anchor), "anchor_ns": anchor,
            "body": [dt(start), dt(end)], "body_ns": [start, end],
            "inputs": [self.input(j) for j in range(c["inputs_start"][w], c["inputs_end"][w])],
        }

    def bound_rows(self, w):
        c = self.windows
        start = c["rows_start"][w]
        return self.rows.slice(start, c["rows_end"][w] - start)

    # Batch fast path (opt-in via `function.__escapement_batch__`).

    def try_batch(self, batch_fn):
        """Evaluate every window in the run in one batch call.

        Returns `(instances, arrow_table)` on success, or `None` when the
        batch function declines (`NotImplemented`), raises, or fails
        vectorized output validation — letting the caller fall back to
        per-window execution for exact per-instance / per-window isolation.
        """
        if self.has_own:
            return None
        w_inst = self._windows_t.column("instance").to_pylist()
        w_anchor = self._windows_t.column("anchor").to_pylist()
        n_windows = len(w_inst)
        rows_df = pl.from_arrow(self._rows_t).with_columns(pl.col("time").cast(TIME))
        w_raw = pl.from_arrow(self._windows_t)
        windows_df = w_raw.select(
            pl.arange(0, n_windows, dtype=pl.UInt32, eager=True).alias("window"),
            pl.col("instance"),
            pl.col("anchor").cast(TIME).alias("anchor"),
            pl.col("anchor").alias("anchor_ns"),
            pl.col("body_start").cast(TIME).alias("body_start"),
            pl.col("body_start").alias("body_start_ns"),
            pl.col("body_end").cast(TIME).alias("body_end"),
            pl.col("body_end").alias("body_end_ns"),
        )
        inputs_df = pl.from_arrow(self._inputs_t).drop("port")
        # Copy only non-empty parameter dicts for instances present in this run.
        run_instances = set(w_inst)
        if "parameters" in self.context:
            params_src = self.context["parameters"]
            params = {k: copy.deepcopy(v) for k, v in params_src.items() if k in run_instances}
        else:
            params = {
                k: copy.deepcopy(self.context["instances"][k]["parameters"])
                for k in run_instances
                if self.context["instances"][k]["parameters"]
            }
        batch_context = {"template": self.context["template"], "parameters": params}
        try:
            result = batch_fn(rows_df, windows_df, inputs_df, batch_context)
            if result is NotImplemented:
                return None
            windows_meta = windows_df.select("window", "instance", "body_start_ns", "body_end_ns")
            out_tbl = batch_output_table(result, self.ports, windows_meta)
        except Exception:
            return None
        instances = {}
        for inst, anc in zip(w_inst, w_anchor):
            instances.setdefault(inst, {"evaluated": []})["evaluated"].append(anc)
        return instances, out_tbl

    # Per window.

    def per_window(self, function):
        self._prepare_per_window()
        instances, outputs = {}, []
        for instance, ws in self.by_instance.items():
            own = any(self.inputs["port"][j] is not None
                      for j in range(self.windows["inputs_start"][ws[0]],
                                     self.windows["inputs_end"][ws[0]]))
            evaluate = self.own_instance if own else self.plain_instance
            instances[instance], rows = evaluate(function, instance, ws)
            outputs.extend((instance, *row) for row in rows)
        return instances, outputs

    def plain_instance(self, function, instance, ws):
        failed, rows = [], []
        for w in ws:
            start, end = self.windows["body_start"][w], self.windows["body_end"][w]
            try:
                result = function(self.bound_rows(w), self.call_context(w))
            except BaseException as e:
                failed.append((self.windows["anchor"][w], failure("raised", raised(e))))
                continue
            try:
                rows.extend(window_output(result, self.ports, start, end))
            except Invalid as e:
                failed.append((self.windows["anchor"][w], failure("invalid", str(e))))
        if failed:
            return {**failed[0][1], "windows": [t for t, _ in failed]}, []
        return {"evaluated": [self.windows["anchor"][w] for w in ws]}, rows

    def own_view(self, state, own_inputs):
        """What the own-ports inputs read of `state`: (role, stream, time,
        value key) for each row, numbers compared by ==, as storage does."""
        view = []
        for j in own_inputs:
            c = self.inputs
            times, values = state.get(c["port"][j], ((), ()))
            start, end = c["reads_start"][j], c["reads_end"][j]
            lo = 0 if start is None else bisect_left(times, start)
            hi = len(times) if end is None else bisect_left(times, end)
            if c["latest"][j]:
                lo = max(lo, hi - 1)
            for k in range(lo, hi):
                v, text = values[k]
                key = ("n", v) if v is not None else ("t", text)
                view.append((c["role"][j], c["stream"][j], times[k], key, v, text))
        return view

    def own_instance(self, function, instance, ws):
        read_ports = {self.inputs["port"][j] for w in ws
                      for j in range(self.windows["inputs_start"][w], self.windows["inputs_end"][w])
                      if self.inputs["port"][j] is not None}
        state = {p: tuple(list(x) for x in self.stored.get((instance, p), ([], [])))
                 for p in read_ports}
        original = {p: (list(t), list(v)) for p, (t, v) in state.items()}
        evaluated, rows = [], []
        for w in ws:
            c = self.windows
            anchor, start, end = c["anchor"][w], c["body_start"][w], c["body_end"][w]
            own_inputs = [j for j in range(c["inputs_start"][w], c["inputs_end"][w])
                          if self.inputs["port"][j] is not None]
            now = self.own_view(state, own_inputs)
            if not c["direct"][w] and [r[:4] for r in now] == [
                    r[:4] for r in self.own_view(original, own_inputs)]:
                continue
            frame = self.bound_rows(w)
            if now:
                own = pl.DataFrame({
                    "role": [r[0] for r in now], "stream": [r[1] for r in now],
                    "time": pl.Series([r[2] for r in now], dtype=pl.Int64).cast(TIME),
                    "value": pl.Series([r[4] for r in now], dtype=pl.Float64),
                    "text": pl.Series([r[5] for r in now], dtype=pl.String),
                })
                frame = pl.concat([frame, own]).sort(["role", "stream", "time"])
            try:
                result = function(frame, self.call_context(w))
            except BaseException as e:
                return {**failure("raised", raised(e)), "windows": [anchor]}, []
            try:
                out = window_output(result, self.ports, start, end)
            except Invalid as e:
                return {**failure("invalid", str(e)), "windows": [anchor]}, []
            for port in read_ports:
                times, values = state[port]
                lo, hi = bisect_left(times, start), bisect_left(times, end)
                # As storage replaces a body: a row equal to the one there
                # keeps the value there.
                there = dict(zip(times[lo:hi], values[lo:hi]))
                new = sorted((t, kept(there.get(t), (v, x))) for p, t, v, x in out if p == port)
                times[lo:hi] = [t for t, _ in new]
                values[lo:hi] = [v for _, v in new]
            evaluated.append(anchor)
            rows.extend(out)
        return {"evaluated": evaluated}, rows


def run(header, payloads):
    context = contexts[header["context"]]
    try:
        function = getattr(load(header["module"], header["digest"]), header["name"])
    except BaseException as e:
        send({"type": "result", "failed": failure("load", raised(e))})
        return False
    r = Run(context, payloads)
    batch_fn = getattr(function, "__escapement_batch__", None)
    if callable(batch_fn):
        batched = r.try_batch(batch_fn)
        if batched is not None:
            instances, out = batched
            send({"type": "result", "failed": None, "instances": instances}, [ipc(out)])
            return True
    try:
        instances, outputs = r.per_window(function)
    except Invalid as e:
        send({"type": "result", "failed": failure("invalid", str(e))})
        return False
    except BaseException as e:
        send({"type": "result", "failed": failure("raised", raised(e))})
        return False
    outputs.sort(key=lambda row: (row[0], row[1], row[2]))
    columns = list(zip(*outputs)) if outputs else [[]] * 5
    out = pa.table([pa.array(list(col), type=f.type) for col, f in zip(columns, OUTPUT)],
                   schema=OUTPUT)
    send({"type": "result", "failed": None, "instances": instances}, [ipc(out)])
    return all("evaluated" in o for o in instances.values())


def serve():
    send({"type": "ready", "protocol": PROTOCOL, "pid": os.getpid()})
    while True:
        message = receive()
        if message is None:
            return
        header, payloads = message
        kind = header["type"]
        if kind == "module":
            name = header["module"]
            if name in versions and versions[name]["digest"] != header["digest"]:
                raise RuntimeError(f"{name} is already held at another digest")
            versions[name] = {"digest": header["digest"], "file": header["file"],
                              "package": header["package"], "source": payloads[0]}
        elif kind == "context":
            contexts[header["digest"]] = json.loads(payloads[0])
        elif kind == "run":
            run(header, payloads)
            sys.stdout.flush()
            sys.stderr.flush()
        else:
            raise RuntimeError(f"an unknown message {q(kind)}")


if __name__ == "__main__":
    serve()
