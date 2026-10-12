"""Trusted, pure group functions: (Polars frame, frozen context) -> port/frame dict.

Files are private to one synchronous attempt. No reply channel survives an epoch;
on timeout the Rust parent kills and reaps this process before discarding staging.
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
    context = json.loads((directory / "context.json").read_text())
    with ipc.open_file(directory / "input.arrow") as reader:
        frame = pl.from_arrow(reader.read_all())
    spec = importlib.util.spec_from_file_location("softsensor_function", directory / "function.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    result = getattr(module, sys.argv[2])(frame, context)
    ports = sorted(context["operator"]["outputs"])
    if not isinstance(result, dict) or sorted(result) != ports:
        raise ValueError("function must return every declared port, including empty frames")
    schema = pa.schema([
        ("port", pa.string()), ("event_time_ns", pa.int64()),
        ("sample_key", pa.int64()), ("value", pa.float64()), ("quality", pa.uint32()),
    ])
    tables = []
    expected = {"event_time_ns": pl.Int64, "sample_key": pl.Int64, "value": pl.Float64, "quality": pl.UInt32}
    for port in ports:
        output = result[port]
        if not isinstance(output, pl.DataFrame) or dict(output.schema) != expected:
            raise ValueError(f"{port}: expected schema {expected}, received {getattr(output, 'schema', None)}")
        if output.null_count().sum_horizontal().item() != 0:
            raise ValueError("output cannot contain nulls")
        table = output.with_columns(pl.lit(port).alias("port")).select(schema.names).to_arrow().cast(schema, safe=True)
        tables.append(table)
    with ipc.new_file(directory / "output.arrow", schema) as writer:
        for table in tables:
            writer.write_table(table)
    (directory / "ports.json").write_text(json.dumps(ports))


if __name__ == "__main__":
    main()
