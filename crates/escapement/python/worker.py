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
import hashlib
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


def find(name):
    """The source file of module `name`, whether it is a package, and its
    bytes, without running the module itself (its parent packages are
    imported)."""
    spec = importlib.util.find_spec(name)
    if spec is None:
        raise LookupError(f"no module named {q(name)}")
    if not isinstance(spec.loader, importlib.machinery.SourceFileLoader) or not spec.origin:
        raise LookupError(f"module {q(name)} has no Python source file")
    with open(spec.origin, "rb") as f:
        source = f.read()
    return spec.origin, spec.submodule_search_locations is not None, source


def resolve(header):
    # A new file can leave its directory's cached mtime unchanged.
    importlib.invalidate_caches()
    entries, payloads = [], []
    for asked in header["modules"]:
        name = asked["module"]
        try:
            file, package, source = find(name)
        except Exception as e:
            entries.append({"module": name, "error": f"{type(e).__name__}: {e}"})
            continue
        digest = hashlib.sha256(source).hexdigest()
        sent = digest != asked.get("have")
        entries.append({"module": name, "file": file, "package": package, "digest": digest,
                        "sent": sent})
        if sent:
            payloads.append(source)
    send({"type": "resolved", "modules": entries}, payloads)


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


def check(header):
    try:
        module = load(header["module"], header["digest"])
        getattr(module, header["name"])
        error = None
    except BaseException as e:
        error = excerpt("".join(traceback.format_exception(e)))
    send({"type": "checked", "error": error})


class Invalid(Exception):
    pass


def output_columns(port, frame, vectorized):
    """A returned frame's rows as lists: instances (vectorized), times in
    nanoseconds, values and texts."""
    if not isinstance(frame, pl.DataFrame):
        raise Invalid(f"port {q(port)}: returned a {type(frame).__name__}, not a Polars DataFrame")
    allowed = ("instance", "time", "value", "text") if vectorized else ("time", "value", "text")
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
    for c, dtype in (("value", pl.Float64), ("text", pl.String), ("instance", pl.String)):
        if c in schema and schema[c] not in (dtype, pl.Null):
            raise Invalid(f"port {q(port)}: column {q(c)} must be {dtype}, not {schema[c]}")
    n = frame.height
    times = frame["time"].dt.epoch("ns").to_list() if t != pl.Null else [None] * n
    values = frame["value"].to_list()
    texts = frame["text"].to_list() if "text" in schema else [None] * n
    instances = frame["instance"].to_list() if vectorized else None
    return instances, times, values, texts


def check_rows(rows, owned):
    """Refuses rows (port, time, value, text) unless each has a time in an
    evaluated window's body, exactly one of value and text, a finite number,
    and no port has two rows at one time."""
    seen = set()
    for port, t, v, text in rows:
        if t is None:
            raise Invalid(f"port {q(port)}: a row has no time")
        if (v is None) == (text is None):
            raise Invalid(f"port {q(port)} at {t}: needs exactly one of value and text")
        if v is not None and not math.isfinite(v):
            raise Invalid(f"port {q(port)} at {t}: {v} is not finite")
        if not owned(t):
            raise Invalid(f"port {q(port)} at {t}: the time lies outside the body of every window evaluated")
        if (port, t) in seen:
            raise Invalid(f"port {q(port)} at {t}: two rows at one time")
        seen.add((port, t))


def check_ports(result, ports):
    if not isinstance(result, dict):
        raise Invalid(f"returned a {type(result).__name__}, not a dict of frames by port")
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
        _, times, values, texts = output_columns(port, result[port], False)
        rows.extend(zip([port] * len(times), times, values, texts))
    check_rows(rows, lambda t: start <= t < end)
    return rows


def failure(kind, message):
    return {"kind": kind, "message": message}


def kept(old, new):
    """`old` if it equals `new`, numbers by ==, as storage keeps a stored
    value that a write equals; `new` otherwise. Each is (number, text)."""
    return old if old == new else new


def raised(e):
    return excerpt("".join(traceback.format_exception(e)))


class Run:
    def __init__(self, context, payloads):
        self.context = context
        self.ports = sorted(context["definition"]["ports"])
        windows, inputs, rows, stored = (table(p) for p in payloads)
        self.windows = {c: windows.column(c).to_pylist() for c in windows.column_names}
        self.inputs = {c: inputs.column(c).to_pylist() for c in inputs.column_names}
        self.window_table, self.input_table, self.row_table = windows, inputs, rows
        # Lazily converted for per-window mode; vectorized builds its own frame
        # with instance and anchor columns directly from `self.row_table`.
        self._rows = None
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
        params = self.context["instances"][instance]["parameters"]
        return {
            "template": self.context["template"], "instance": instance,
            "parameters": copy.deepcopy(params) if params else {},
            "anchor": dt(anchor), "anchor_ns": anchor,
            "body": [dt(start), dt(end)], "body_ns": [start, end],
            "inputs": [self.input(j) for j in range(c["inputs_start"][w], c["inputs_end"][w])],
        }

    def bound_rows(self, w):
        if self._rows is None:
            self._rows = (
                pl.from_arrow(self.row_table)
                .drop("window")
                .with_columns(pl.col("time").cast(TIME))
            )
        c = self.windows
        start = c["rows_start"][w]
        return self._rows.slice(start, c["rows_end"][w] - start)

    # Per window.

    def per_window(self, function):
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

    # Vectorized.

    def vectorized(self, function):
        windows = pl.from_arrow(self.window_table)
        inputs = pl.from_arrow(self.input_table)
        rows = pl.from_arrow(self.row_table)
        times = lambda frame, names: frame.with_columns(pl.col(n).cast(TIME) for n in names)
        tagged = lambda frame: pl.DataFrame({
            "instance": windows["instance"].gather(frame["window"]),
            "anchor": windows["anchor"].gather(frame["window"]),
        }).hstack(frame.drop("window"))
        rows = times(tagged(rows), ["anchor", "time"])
        inputs = times(tagged(inputs).drop("port", "latest"),
                       ["anchor", "reads_start", "reads_end",
                        "covers_start", "covers_end"])
        windows = times(windows.select("instance", "anchor", "body_start", "body_end"),
                        ["anchor", "body_start", "body_end"])
        context = {
            "template": self.context["template"],
            "instances": {
                k: {
                    "parameters": copy.deepcopy(p) if (p := self.context["instances"][k]["parameters"]) else {}
                }
                for k in self.by_instance
            },
            "windows": windows, "inputs": inputs,
        }
        result = function(rows, context)
        every = lambda message: ({k: {**failure("invalid", message),
                                      "windows": [self.windows["anchor"][w] for w in ws]}
                                  for k, ws in self.by_instance.items()}, [])
        try:
            check_ports(result, self.ports)
            columns = {port: output_columns(port, result[port], True) for port in self.ports}
        except Invalid as e:
            return every(str(e))
        mine = {k: [] for k in self.by_instance}
        for port in self.ports:
            for instance, t, v, text in zip(*columns[port]):
                if instance not in mine:
                    raise Invalid(f"returned a row for {q(instance)}, which is not in the run")
                mine[instance].append((port, t, v, text))
        instances, outputs = {}, []
        for instance, ws in self.by_instance.items():
            bodies = sorted((self.windows["body_start"][w], self.windows["body_end"][w]) for w in ws)
            starts = [s for s, _ in bodies]

            def owned(t, bodies=bodies, starts=starts):
                k = bisect_left(starts, t + 1) - 1
                return k >= 0 and bodies[k][0] <= t < bodies[k][1]

            anchors = [self.windows["anchor"][w] for w in ws]
            try:
                check_rows(mine[instance], owned)
            except Invalid as e:
                instances[instance] = {**failure("invalid", str(e)), "windows": anchors}
                continue
            instances[instance] = {"evaluated": anchors}
            outputs.extend((instance, *row) for row in mine[instance])
        return instances, outputs


def run(header, payloads):
    context = contexts[header["context"]]
    try:
        function = getattr(load(header["module"], header["digest"]), header["name"])
    except BaseException as e:
        send({"type": "result", "failed": failure("load", raised(e))})
        return False
    r = Run(context, payloads)
    try:
        if header["mode"] == "per_window":
            instances, outputs = r.per_window(function)
        else:
            instances, outputs = r.vectorized(function)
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
        if kind == "resolve":
            resolve(header)
        elif kind == "module":
            name = header["module"]
            if name in versions and versions[name]["digest"] != header["digest"]:
                raise RuntimeError(f"{name} is already held at another digest")
            versions[name] = {"digest": header["digest"], "file": header["file"],
                              "package": header["package"], "source": payloads[0]}
        elif kind == "context":
            contexts[header["digest"]] = json.loads(payloads[0])
        elif kind == "check":
            check(header)
        elif kind == "run":
            run(header, payloads)
            sys.stdout.flush()
            sys.stderr.flush()
        else:
            raise RuntimeError(f"an unknown message {q(kind)}")


if __name__ == "__main__":
    serve()
