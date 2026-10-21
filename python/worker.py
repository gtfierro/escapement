"""Trusted, pure group functions: (Polars frame, frozen context) -> port/frame dict.

Usage: worker.py DIRECTORY ENTRYPOINT GROUPS, or worker.py --pool DIRECTORY.
Group i reads input-i.arrow/context-i.json and writes output-i.arrow. Pooled
workers import one immutable module and serve serial jobs over bounded JSON
frames; user output goes to per-job logs. The parent kills and reaps failures.
"""
import os
import traceback
import importlib.util
import json
import pathlib
import sys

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


def main(module=None):
    directory = pathlib.Path(sys.argv[1])
    if module is None:
        module = load_module(directory)
    function = getattr(module, sys.argv[2])
    schema = pa.schema([
        ("port", pa.string()), ("event_time_ns", pa.int64()), ("sample_key", pa.int64()),
        ("value", pa.float64()), ("text", pa.string()), ("quality", pa.uint32()),
    ])
    expected = {"event_time_ns": pl.Int64, "sample_key": pl.Int64, "value": pl.Float64,
                "text": pl.String, "quality": pl.UInt32}
    ports = None
    # One process evaluates every affected group of an operator for an epoch.
    for index in range(int(sys.argv[3])):
        context = json.loads((directory / f"context-{index}.json").read_text())
        with ipc.open_file(directory / f"input-{index}.arrow") as reader:
            frame = pl.from_arrow(reader.read_all())
        result = function(frame, context)
        ports = sorted(context["operator"]["outputs"])
        if not isinstance(result, dict) or sorted(result) != ports:
            raise ValueError("function must return every declared port, including empty frames")
        with ipc.new_file(directory / f"output-{index}.arrow", schema) as writer:
            for port in ports:
                output = result[port]
                # Numeric functions may leave out the text column.
                if isinstance(output, pl.DataFrame) and "text" not in output.columns:
                    output = output.with_columns(pl.lit(None, pl.String).alias("text"))
                if not isinstance(output, pl.DataFrame) or dict(output.schema) != {
                    name: expected[name] for name in output.columns if name in expected
                } or set(output.columns) != set(expected):
                    raise ValueError(f"{port}: expected schema {expected}, received {getattr(output, 'schema', None)}")
                keys = output.select("event_time_ns", "sample_key", "quality")
                if keys.null_count().sum_horizontal().item() != 0:
                    raise ValueError("output keys and quality cannot be null")
                if (output["value"].is_null() == output["text"].is_null()).any():
                    raise ValueError("each output row needs exactly one of value and text")
                table = output.with_columns(pl.lit(port).alias("port")).select(schema.names)
                writer.write_table(table.to_arrow().cast(schema, safe=True))
    (directory / "ports.json").write_text(json.dumps(ports))


def serve():
    root = pathlib.Path(sys.argv[2])
    channel = sys.stdin.buffer
    sys.stdin = open(os.devnull)
    idle_log = os.dup(sys.stderr.fileno())
    module = load_module(root)

    def reply(kind, job_id=None):
        _protocol.write((json.dumps({"protocol": 1, "type": kind, "id": job_id}) + "\n").encode())

    reply("ready")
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
        with (directory / "worker.log").open("w") as log:
            sys.stdout.flush()
            sys.stderr.flush()
            os.dup2(log.fileno(), 1)
            os.dup2(log.fileno(), 2)
            try:
                sys.argv = [__file__, str(directory), request["entrypoint"], str(request["groups"])]
                main(module)
                success = True
            except BaseException:
                traceback.print_exc()
            finally:
                sys.stdout.flush()
                sys.stderr.flush()
                os.dup2(idle_log, 1)
                os.dup2(idle_log, 2)
        reply("finished" if success else "failed", request["id"])
        if not success:
            return  # Mutable process state is uncertain after a failed function.


if __name__ == "__main__":
    if sys.argv[1] == "--pool":
        serve()
    else:
        main()
