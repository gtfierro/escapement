"""Verify a relocated backup on a disposable copy of a drained replay.

The only original-store access is a byte copy under the ownership lock.
Verify the quiescent catalogs outside the engine, then hide the source
path before testing a fresh write, receipt replay and historical read.
"""

import argparse
import json
from pathlib import Path
import shutil
from tempfile import TemporaryDirectory
from time import monotonic

import duckdb
from escapement import Engine

from evidence import benchmark_lock, check_status, check_wheel, file_hash
from inputs import Digests, live, require, snapshot_digest
from profile_maintenance import copy_store
from progress import trace


def inventory(store):
    """Count and fingerprint all catalog rows without depending on storage order."""
    result = {}
    with duckdb.connect(str(store / "catalog.duckdb"), read_only=True,
                        config={"threads": 4, "memory_limit": "8GB"}) as db:
        for name, in db.execute("SHOW TABLES").fetchall():
            table = '"' + name.replace('"', '""') + '"'
            row = db.execute(f"SELECT count(*), bit_xor(hash(t)), sum(hash(t)::HUGEINT) "
                             f"FROM {table} t").fetchone()
            if name in ("staged_segments", "retired_segments"):
                require(not row[0], "expected drained cleanup queues")
            result[name] = row
        paths = db.execute("SELECT path, digest FROM segments ORDER BY path").fetchall()
    for relative, digest in paths:
        path = store / relative
        require(path.resolve().is_relative_to(store.resolve()), "invalid segment path")
        require(file_hash(path) == digest, f"segment digest mismatch {relative}")
    return result


def resume(store, settings, epoch, previous):
    """Retry one acknowledged request after restart and compare both retained epochs."""
    offset = 9_000_000
    payload = live(1213, offset)
    expected = Digests()
    expected.add(payload)
    lo = payload.column("time")[0].as_py()
    names = list(expected.counts)
    for attempt in range(2):
        with Engine.open(store, **settings) as engine:
            check_status(engine.status())
            if not attempt:
                for key in ("accepted", "applied", "published", "settled", "retention", "sealed_files"):
                    require(engine.status()[key] == previous[key], f"restored {key} changed")
            require(not snapshot_digest(engine.snapshot(epoch), names, lo, lo+1), "history changed")
            receipt = engine.write("restore", "retry", payload)
            require(receipt.sequence == previous["accepted"] + 1, "incorrect receipt after restore")
            snapshot = engine.snapshot(after=receipt, built=True, timeout=120)
            require(snapshot_digest(snapshot, names, lo, lo+1) == expected.finish(), "wrong payload")
            del snapshot
            engine.flush()
            status = engine.status()
            check_status(status)
            require(status["applied"] == status["accepted"] == receipt.sequence
                    and not status["change_log"], "restore failed to drain")
            print("restart", attempt, "receipt", receipt.sequence, "epoch", status["published"], flush=True)


def main(args):
    """Hold the benchmark lock through creation and cleanup of both private stores."""
    started = monotonic()
    events = trace(args.source / "events.jsonl")
    env = next(events)
    last = None
    for last in events:
        pass
    require(last and last["event"] == "reopened", "replay did not finish")
    previous = last["status"]
    check_status(previous)
    require(previous["accepted"] == previous["applied"] and not previous["change_log"]
            and previous["settled"] == previous["published"], "undrained replay")
    settings = dict(env["settings"], retention=None, memory_limit="16GB")
    print(check_wheel(Engine, args.wheel, settings), flush=True)
    require(not args.output.resolve().is_relative_to(args.source.resolve()), "nested output")
    args.output.mkdir()
    with benchmark_lock(), TemporaryDirectory(dir=args.output) as temp:
        source, backup, restored = (Path(temp) / part for part in ("source", "backup", "restored"))
        copy_store(args.source / "store", source)
        size = sum(p.stat().st_size for p in source.rglob("*") if p.is_file())
        require(shutil.disk_usage(temp).free > size + 65_000_000_000, "insufficient backup space")
        print("copied", size, monotonic()-started, flush=True)
        with Engine.open(source, **settings) as engine:
            check_status(engine.status())
            require(engine.status()["published"] == previous["published"], "wrong replay epoch")
            epoch = engine.backup(backup)
            require(epoch == previous["published"], "backup epoch changed")
        print("backed up", epoch, monotonic()-started, flush=True)
        expected = inventory(source)
        (args.output / "source.json").write_text(json.dumps(expected, indent=2))
        source.rename(Path(temp) / "offline")
        backup.rename(restored)
        actual = inventory(restored)
        (args.output / "restored.json").write_text(json.dumps(actual, indent=2))
        require(expected == actual, "restored catalog differs")
        print("checked", len(actual), "tables", actual["segments"][0], "segments",
              monotonic()-started, flush=True)
        resume(restored, settings, epoch, previous)
    print("verified", monotonic()-started, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    main(parser.parse_args())
