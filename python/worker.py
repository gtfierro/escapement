"""Trusted, pure group functions: (Polars frame, frozen context) -> port/frame dict.

Usage: worker.py DIRECTORY ENTRYPOINT GROUPS. Group i reads input-i.arrow and
context-i.json and writes output-i.arrow. Files are private to one synchronous
attempt. No reply channel survives an epoch; on timeout the Rust parent kills
and reaps this process before discarding staging.
"""
import importlib.util
import json
import pathlib
import sys

import polars as pl
import pyarrow as pa
import pyarrow.ipc as ipc


def main():
    directory = pathlib.Path(sys.argv[1])
    spec = importlib.util.spec_from_file_location("escapement_function", directory / "function.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    function = getattr(module, sys.argv[2])
    schema = pa.schema([
        ("port", pa.string()), ("event_time_ns", pa.int64()),
        ("sample_key", pa.int64()), ("value", pa.float64()), ("quality", pa.uint32()),
    ])
    expected = {"event_time_ns": pl.Int64, "sample_key": pl.Int64, "value": pl.Float64, "quality": pl.UInt32}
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
                if not isinstance(output, pl.DataFrame) or dict(output.schema) != expected:
                    raise ValueError(f"{port}: expected schema {expected}, received {getattr(output, 'schema', None)}")
                if output.null_count().sum_horizontal().item() != 0:
                    raise ValueError("output cannot contain nulls")
                table = output.with_columns(pl.lit(port).alias("port")).select(schema.names)
                writer.write_table(table.to_arrow().cast(schema, safe=True))
    (directory / "ports.json").write_text(json.dumps(ports))


if __name__ == "__main__":
    main()
