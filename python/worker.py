"""Trusted, pure group functions: (Polars frame, frozen context) -> port/frame dict.

Usage: worker.py DIRECTORY ENTRYPOINT GROUPS, or worker.py --pool DIRECTORY.
Group i reads input-i.arrow/context-i.json and writes output-i.arrow; a
sequential run also writes evaluated-i.json, the windows it evaluated. Pooled
workers import one immutable module and serve serial jobs over bounded JSON
frames; user output goes to per-job logs. The parent kills and reaps failures.
"""
import os
import traceback
import importlib.util
import json
import pathlib
import sys
from time import perf_counter_ns

if address_space := os.environ.pop("ESCAPEMENT_WORKER_ADDRESS_SPACE", None):
    import resource

    limit = int(address_space)
    resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

# Keep the protocol on a private descriptor. Prints and native writes to fd 1
# go to the bounded log, including during imports; subprocesses cannot inherit
# the duplicated protocol descriptor through exec.
_protocol = None
if len(sys.argv) > 1 and sys.argv[1] == "--pool":
    _protocol = os.fdopen(os.dup(sys.stdout.fileno()), "wb", buffering=0)
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())

import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc


def load_module(directory):
    spec = importlib.util.spec_from_file_location("escapement_function", directory / "function.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


SCHEMA = pa.schema([
    ("port", pa.string()), ("event_time_ns", pa.int64()), ("sample_key", pa.int64()),
    ("value", pa.float64()), ("text", pa.string()), ("quality", pa.uint32()),
])
EXPECTED = {"event_time_ns": pl.Int64, "sample_key": pl.Int64, "value": pl.Float64,
            "text": pl.String, "quality": pl.UInt32}
OUTPUT_COLUMNS = list(EXPECTED)
INPUT_COLUMNS = ["role", "stream", *EXPECTED]


def checked(result, ports):
    """The function's result as (port, frame) pairs in ``EXPECTED`` column
    order, after the output checks. Small frames are checked through Python
    lists, which costs less than a Polars expression per window."""
    if not isinstance(result, dict) or sorted(result) != ports:
        raise ValueError("function must return every declared port, including empty frames")
    outputs = []
    for port in ports:
        output = result[port]
        # Numeric functions may leave out the text column.
        if isinstance(output, pl.DataFrame) and "text" not in output.columns:
            output = output.with_columns(pl.lit(None, pl.String).alias("text"))
        if not isinstance(output, pl.DataFrame) or dict(output.schema) != {
            name: EXPECTED[name] for name in output.columns if name in EXPECTED
        } or set(output.columns) != set(EXPECTED):
            raise ValueError(f"{port}: expected schema {EXPECTED}, received {getattr(output, 'schema', None)}")
        if any(output[name].null_count() for name in ("event_time_ns", "sample_key", "quality")):
            raise ValueError("output keys and quality cannot be null")
        if output.height <= 64:
            exclusive = all((value is None) != (text is None) for value, text
                            in zip(output["value"].to_list(), output["text"].to_list()))
        else:
            exclusive = not (output["value"].is_null() == output["text"].is_null()).any()
        if not exclusive:
            raise ValueError("each output row needs exactly one of value and text")
        outputs.append((port, output[OUTPUT_COLUMNS]))
    return outputs


def records(frame, columns):
    """A frame's rows as dicts of ``columns``."""
    return [dict(zip(columns, row)) for row in zip(*(frame[name].to_list() for name in columns))]


def keyed(outputs):
    """Output rows by port as a set, to compare a result with a stored one."""
    return {(port, *(row[name] for name in OUTPUT_COLUMNS))
            for port, rows in outputs.items() for row in rows}


def sequence(function, frame, context, ports):
    """Evaluates a sequential run's windows in order, each handed the latest
    earlier output as ``previous``. Stops after the first window that hands
    on unchanged state, by the engine's rule, and returns every result with
    the number of windows evaluated."""
    run = context.pop("sequence")
    windows = {key[0] if isinstance(key, tuple) else key: rows for key, rows
               in frame.partition_by("window_ns", as_dict=True, include_key=False).items()}
    empty = frame.clear().drop("window_ns")
    previous = run["windows"][0].get("previous")
    dirty = run["dirty"]
    outputs, evaluated = [], 0
    for window, stored, direct in zip(run["windows"], run["stored"], run["direct"]):
        rows = windows.get(window["window_ns"], empty)
        call = {**context, **window}
        call.pop("previous", None)
        if previous is not None:
            call["previous"] = previous
        result = checked(function(rows, call), ports)
        outputs.extend(result)
        evaluated += 1
        written = {port: sorted(records(output, OUTPUT_COLUMNS),
                                key=lambda row: (row["event_time_ns"], row["sample_key"]))
                   for port, output in result}
        wrote = keyed(written) != keyed(stored)
        carries = any(written.values())
        if carries:
            previous = {"window_ns": window["window_ns"],
                        "rows": records(rows, INPUT_COLUMNS), "outputs": written}
        dirty = (direct or wrote) if carries else (dirty or wrote)
        if not dirty:
            break
    return outputs, evaluated


def main(module=None):
    directory = pathlib.Path(sys.argv[1])
    if module is None:
        module = load_module(directory)
    function = getattr(module, sys.argv[2])
    function_ns = 0

    def invoke(frame, context):
        nonlocal function_ns
        started = perf_counter_ns()
        result = function(frame, context)
        function_ns += perf_counter_ns() - started
        return result

    ports = None
    # One process evaluates every affected group of an operator for an epoch.
    for index in range(int(sys.argv[3])):
        context = json.loads((directory / f"context-{index}.json").read_text())
        if "declarations" in context:
            declarations = context.pop("declarations")
            windows = context.get("sequence", context)["windows"]
            for window in windows:
                for i, span in enumerate(window["inputs"]):
                    decl = declarations[span["declaration"]]
                    window["inputs"][i] = {
                        "context": decl["context"].copy(),
                        "role": decl["role"],
                        "span_end_ns": span["span_end_ns"],
                        "span_start_ns": span["span_start_ns"],
                        "stream": decl["stream"],
                        "valid_from": decl["valid_from"],
                        "valid_to": decl["valid_to"],
                    }
        with ipc.open_file(directory / f"input-{index}.arrow") as reader:
            frame = pl.from_arrow(reader.read_all())
        ports = sorted(context["operator"]["outputs"])
        if "sequence" in context:
            outputs, evaluated = sequence(invoke, frame, context, ports)
            (directory / f"evaluated-{index}.json").write_text(json.dumps(evaluated))
        else:
            result = invoke(frame, context)
            outputs = checked(result, ports)
        by_port = {}
        for port, output in outputs:
            by_port.setdefault(port, []).append(output)
        with ipc.new_file(directory / f"output-{index}.arrow", SCHEMA) as writer:
            for port, frames in by_port.items():
                table = pl.concat(frames).with_columns(pl.lit(port).alias("port"))
                writer.write_table(table.select(SCHEMA.names).to_arrow().cast(SCHEMA, safe=True))
    (directory / "ports.json").write_text(json.dumps(ports))
    return function_ns


def serve():
    root = pathlib.Path(sys.argv[2])
    channel = sys.stdin.buffer
    sys.stdin = open(os.devnull)
    idle_log = os.dup(sys.stderr.fileno())
    module = load_module(root)

    def reply(kind, job_id=None, **extra):
        message = {"protocol": 1, "type": kind, "id": job_id, **extra}
        _protocol.write((json.dumps(message) + "\n").encode())

    # The PID identifies this interpreter even when the engine started a launcher
    # (a Windows virtual environment's python.exe) rather than it.
    reply("ready", pid=os.getpid())
    while True:
        frame = channel.readline(65537)
        if not frame:
            return
        if len(frame) > 65536 or not frame.endswith(b"\n"):
            raise ValueError("invalid worker control frame")
        request = json.loads(frame)
        if request["protocol"] != 1:
            raise ValueError("worker protocol mismatch")
        directory = pathlib.Path(request["directory"])
        success = False
        function_ns = None
        with (directory / "worker.log").open("w") as log:
            sys.stdout.flush()
            sys.stderr.flush()
            os.dup2(log.fileno(), 1)
            os.dup2(log.fileno(), 2)
            try:
                sys.argv = [__file__, str(directory), request["entrypoint"], str(request["groups"])]
                function_ns = main(module)
                success = True
            except BaseException:
                traceback.print_exc()
            finally:
                sys.stdout.flush()
                sys.stderr.flush()
                os.dup2(idle_log, 1)
                os.dup2(idle_log, 2)
        reply("finished" if success else "failed", request["id"], function_ns=function_ns)
        if not success:
            return  # Mutable process state is uncertain after a failed function.


if __name__ == "__main__":
    if sys.argv[1] == "--pool":
        serve()
    else:
        main()
