"""Replay archived inputs through the packaged Acquirium hourly adapter.

Read the two Phase 2 exports in complete stream ranges. Each process
compiles the same local transform and compares its outputs, including
empty streams, against the independent audit predictions. No store is
opened and no archive data is modified.
"""

import argparse
from concurrent.futures import ProcessPoolExecutor
from importlib.util import module_from_spec, spec_from_file_location
import json
from multiprocessing import get_context
from pathlib import Path
from time import monotonic

import numpy as np
import polars as pl
import pyarrow.parquet as pq

from evidence import benchmark_lock, file_hash
from inputs import ARCHIVE_ROWS, Digests, PLANS, require

TIME = pl.Datetime("ns", "UTC")
HOUR = 3_600_000_000_000


def compile_adapter(script):
    """Run the trusted local script through the application's worker packager."""
    from acquirium.transforms import Transforms

    global adapter
    spec = spec_from_file_location("hourly_outliers", script)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    declaration = module.hourly_outliers.declaration()
    fn, modules, _ = Transforms(None, None, None)._function(declaration, None, None)
    namespace = {"__name__": fn["module"]}
    exec(modules[0][-1], namespace)
    adapter = namespace[fn["name"]].__escapement_batch__


def evaluate(sample, binding, output):
    """Never split a UTC hour, even when it exceeds the ordinary row budget."""
    if sample.is_empty():
        return None
    times = sample["t"].to_numpy()
    require((np.diff(times) > 0).all(), "source keys out of order")
    hour = times // HOUR
    cuts = np.r_[0, 1 + np.flatnonzero(hour[1:] != hour[:-1]), len(times)]
    first = 0
    stream, role, instance = (binding[key] for key in ("stream", "role", "instance"))
    digest = Digests()
    while first < len(cuts) - 1:
        limit = np.searchsorted(cuts, cuts[first] + 200_000, side="right") - 1
        last = min(first + 2048, max(first + 1, limit))
        anchors = hour[cuts[first:last]] * HOUR
        ids = np.arange(len(anchors), dtype=np.uint32)
        rows = sample.slice(int(cuts[first]), int(cuts[last] - cuts[first])).select(
            pl.Series("window", np.repeat(ids, np.diff(cuts[first:last + 1]))),
            pl.lit(role).alias("role"), pl.lit(stream).alias("stream"),
            pl.col("t").cast(TIME).alias("time"), pl.col("v").alias("value"),
            pl.col("txt").alias("text"))
        windows = pl.DataFrame({"window": ids, "anchor_ns": anchors}).with_columns(
            pl.lit(instance).alias("instance"), pl.col("anchor_ns").cast(TIME).alias("anchor"),
            pl.col("anchor_ns").cast(TIME).alias("body_start"),
            (pl.col("anchor_ns") + HOUR).cast(TIME).alias("body_end"))
        info = windows.select("window", pl.lit(role).alias("role"), pl.lit(stream).alias("stream"),
                              pl.lit(binding["context"]).alias("context"))
        result = adapter(rows, windows, info, {"parameters": {instance: {}}})["canonical"]
        view = result.select(pl.lit(output).alias("stream"), pl.col("time").cast(pl.Int64),
                             pl.col("value").alias("number"), "text")
        for batch in view.to_arrow().to_batches():
            digest.add(batch)
        first = last
    return digest.finish().get(output)


def check_range(task):
    """Read shared row groups once, then trim both edges to complete bindings."""
    path, groups, first, items = task
    frame = pl.from_arrow(pq.ParquetFile(path).read_row_groups(groups, use_threads=False))
    ids = frame["idx"].to_numpy()
    require((ids[1:] >= ids[:-1]).all(), "unordered export")
    cuts = np.searchsorted(ids, np.arange(first, first + len(items) + 1))
    answers = []
    for (binding, output, expected), start, end in zip(items, cuts, cuts[1:]):
        sample = frame.slice(int(start), int(end - start))
        actual = evaluate(sample, binding, output)
        require(actual == expected, f"{output} expected {expected}, got {actual}")
        answers.append((output, sample.height, actual))
    return answers


def tasks(root):
    """Check coverage of all plan bindings and predictions across both exports."""
    plan = json.loads((PLANS / "active.json").read_text())
    bindings = {b["stream"]: b for b in plan["bindings"]}
    expected = json.loads((root / "predicted.json").read_text())
    outputs = set()
    for folder in (root, root / "rest"):
        meta = json.loads((folder / "streams.json").read_text())
        path = folder / "source.parquet"
        file = pq.ParquetFile(path)
        bounds = [file.metadata.row_group(i).column(0).statistics
                  for i in range(file.num_row_groups)]
        for first in range(0, len(meta), 16):
            items = []
            for row in meta[first:first + 16]:
                output = row["output"]
                require(output not in outputs, "duplicate output")
                outputs.add(output)
                items.append((bindings.pop(row["source"]), output, expected.pop(output, None)))
            groups = [i for i, b in enumerate(bounds) if b.min < first + len(items) and b.max >= first]
            yield path, groups, first, items
    require(not bindings and not expected and len(outputs) == len(plan["bindings"]),
            "incomplete binding coverage")


def main(args):
    """Write incremental verified digests and require the exact archive input count."""
    start = monotonic()
    n = rows = kept = nonempty = 0
    with benchmark_lock(), args.output.open("x") as out, ProcessPoolExecutor(
            args.workers, mp_context=get_context("spawn"), initializer=compile_adapter,
            initargs=(args.script,)) as pool:
        print("script", file_hash(args.script), "expected", file_hash(args.audit / "predicted.json"),
              flush=True)
        for results in pool.map(check_range, tasks(args.audit)):
            for output, count, actual in results:
                n += 1
                rows += count
                if actual:
                    nonempty += 1
                    kept += actual[0]
                print(json.dumps([output, count, actual]), file=out)
            out.flush()
            if n % 512 < len(results):
                print(round(monotonic() - start, 1), n, rows, kept, flush=True)
    require(rows == ARCHIVE_ROWS, "wrong source row count")
    print("verified", n, "inputs", rows, "nonempty", nonempty, "kept", kept,
          "seconds", round(monotonic() - start, 1))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit", type=Path, required=True)
    parser.add_argument("--script", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workers", type=int, default=8)
    main(parser.parse_args())
