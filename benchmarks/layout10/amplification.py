"""Measure Parquet rewrite amplification in an append-only archive replay.

A directory listing can include staged or retired files. Never treat the
listing as a snapshot. Infer successive replacements only for fixed routes
where every sampled cut has an independently matching source row count.
"""

import argparse
from collections import Counter, defaultdict
import json
import os
from pathlib import Path
from time import monotonic, sleep

import pyarrow.parquet as pq

from inputs import DAY, require
from progress import trace


def capture(directory, output, seconds):
    """Sample immutable footer bounds once per file without taking a database lock."""
    seen = set()
    deadline = monotonic() + seconds
    with output.open("x", buffering=1) as log:
        while monotonic() < deadline:
            for path in (directory / "store/segments/sources").glob("*.parquet"):
                if path.name in seen:
                    continue
                seen.add(path.name)
                try:
                    # Holding this descriptor keeps the bytes readable if
                    # collection removes the name during metadata decoding.
                    with path.open("rb") as file:
                        stat = os.fstat(file.fileno())
                        meta = pq.read_metadata(file)
                except FileNotFoundError:
                    continue
                bounds = {}
                for key, index in (("id", 0), ("time", 1), ("epoch", 4)):
                    stats = [meta.row_group(i).column(index).statistics
                             for i in range(meta.num_row_groups)]
                    bounds[key] = [min(s.min for s in stats), max(s.max for s in stats)]
                log.write(json.dumps(dict(file=path.name, created=stat.st_mtime_ns,
                                          rows=meta.num_rows, size=stat.st_size, **bounds)) + "\n")
            sleep(1)


def measure(events, files, start, end):
    """Cross-check each settled prefix against receipts and increasing file lengths in rows.

    The first generation is a baseline. Require every subsequent generation
    to advance settlement and replace the same set of growing groups. This
    deliberately rejects seal-only steps, deletions, regrouping and gaps.
    """
    require(0 <= start < end, "choose a nonempty range of generations")
    samples = {}
    requests = {}
    published = Counter()
    width = None
    for event in events:
        kind = event["event"]
        if kind == "environment":
            width = event["settings"]["partition_interval"] * 1_000_000_000
        elif kind == "offered":
            requests[event["request"]] = event["rows"]
        elif kind == "observed" and "source_ms" in event:
            published[event["epoch"]] += requests.pop(event["request"])
        elif kind == "sample":
            samples.setdefault(event["status"]["generation"], event)
    require(width and all(i in samples for i in range(start, end + 1)),
            "need the policy and a sample from every generation")
    low = samples[start]["status"]["settled"]
    high = samples[end]["status"]["settled"]
    groups = defaultdict(list)
    for file in files:
        # Append-only groups retain their earliest stream ID and version
        # in this trace. If a route changes, the coverage checks below fail.
        first, last = file["time"]
        span = (first - 4 * DAY) // width
        require(span == (last - 4 * DAY) // width, "unexpected partition boundary")
        if file["epoch"][1] <= high:
            groups[span, file["id"][0], file["epoch"][0]].append(file)

    active = []
    for versions in groups.values():
        versions.sort(key=lambda f: f["epoch"][1])
        before = [v for v in versions if v["epoch"][1] <= low]
        after = [v for v in versions if v["epoch"][1] > low]
        if after:
            require(before and len(after) == end - start, "incomplete or changing file series")
            active.append([before[-1], *after])
    require(active, "no replacements captured")
    cuts = []
    previous = low
    for i in range(1, end - start + 1):
        status = samples[start + i]["status"]
        through = status["settled"]
        parts = [chain[i] for chain in active]
        require(all(previous < f["epoch"][1] <= through for f in parts),
                "file epoch outside sampled cut")
        added = sum(published[q] for q in range(previous + 1, through + 1))
        growth = [c[i]["rows"] - c[i - 1]["rows"] for c in active]
        require(min(growth) > 0 and sum(growth) == added,
                f"file growth differs from published rows at generation {start + i}")
        cuts.append({"generation": start + i, "settled": through, "added": added,
                     "rows": sum(f["rows"] for f in parts), "bytes": sum(f["size"] for f in parts)})
        previous = through
    added = sum(c["added"] for c in cuts)
    rows = sum(c["rows"] for c in cuts)
    size = sum(c["bytes"] for c in cuts)
    return {"groups": len(active), "added": added, "file_rows": rows, "file_bytes": size,
            "net_file_bytes": sum(c[-1]["size"] - c[0]["size"] for c in active),
            "rows_per_added_row": rows / added, "bytes_per_added_row": size / added,
            "seconds": (samples[end]["t_ns"] - samples[start]["t_ns"]) / 1e9, "cuts": cuts}


def main():
    """Capture new measurements or analyze an existing footer sample and replay trace."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("footers", type=Path)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--capture-seconds", type=int)
    action.add_argument("--generations", type=int, nargs=2, metavar=("START", "END"))
    args = parser.parse_args()
    if args.capture_seconds is not None:
        require(args.capture_seconds > 0, "capture duration must be positive")
        capture(args.directory, args.footers, args.capture_seconds)
    else:
        result = measure(trace(args.directory / "events.jsonl"), trace(args.footers), *args.generations)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
