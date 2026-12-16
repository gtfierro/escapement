"""Rehearse a closed archive restore without opening the original database.

Copy the immutable database, WAL and archived plans as a set. Verify the
bytes before attaching the relocated copy read-only. Only scratch files
are disposable. This inventory cannot certify application configuration,
ingress fencing or compatibility of the deployed server binary.
"""

import argparse
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic

from evidence import benchmark_lock, file_hash
from inputs import archive_reader, require, source_names


def watermark(db):
    """Check the sequence boundary separately from physical backup integrity."""
    states = db.execute(
        "SELECT layout, published, retention, applied, accepted "
        "FROM legacy.store_state CROSS JOIN legacy.log_state"
    ).fetchall()
    require(len(states) == 1, "ambiguous legacy state")
    layout, published, retention, applied, accepted = states[0]
    require(layout == 8 and 0 <= applied <= accepted, "bad layout or log counters")
    pending = db.execute(
        "SELECT seq, kind FROM legacy.log WHERE seq > ? ORDER BY seq", [applied]
    ).fetchall()
    require(len(pending) == accepted - applied and
            all(seq == applied + i for i, (seq, _) in enumerate(pending, 1)),
            "incomplete pending log")
    return dict(layout=layout, published=published, retention=retention, applied=applied,
                accepted=accepted, pending=pending, drained=applied == accepted)


def verify(database, plans, output):
    """Check backup identity, the legacy watermark and the source row count."""
    started = monotonic()
    paths = [database, Path(str(database) + ".wal"), plans / "active.json", plans / "candidate.json"]
    for path in paths:
        require(path.is_file() and not path.stat().st_mode & 0o222, f"need a frozen input at {path}")
    size = sum(path.stat().st_size for path in paths)
    require(shutil.disk_usage(output.parent).free > size + 65_000_000_000, "insufficient scratch")
    with benchmark_lock(), TemporaryDirectory(dir=output.parent) as temp:
        root = Path(temp)
        backup = root / "backup"
        backup.mkdir()
        for path in paths:
            shutil.copyfile(path, backup / path.name)
        copied = monotonic() - started
        restored = backup.rename(root / "restore")
        hashes = {}
        for path in paths:
            digest = file_hash(path)
            require(file_hash(restored / path.name) == digest, f"copy differs for {path.name}")
            hashes[path.name] = digest
            print(path.name, digest, flush=True)
        checked = monotonic() - started
        with archive_reader(restored / database.name, root / "spill") as db:
            state = watermark(db)
            print("state", state, flush=True)
            sources = len(source_names(db))
            rows, = db.execute(
                "SELECT count(*) FROM legacy.readings r JOIN legacy.streams s "
                "ON r.stream = s.id WHERE s.kind = 'source'"
            ).fetchone()
            require(rows > 0, "empty source inventory")
        result = dict(sha256=hashes, bytes=size, state=state,
                      sources=sources, rows=rows, copied_s=copied, checked_s=checked,
                      total_s=monotonic() - started)
    with output.open("x") as report:
        json.dump(result, report, indent=2)
    print(result)
    if not state["drained"]:
        raise SystemExit("HOLD: backup verified but accepted work remains unpublished")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("plans", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    verify(args.database, args.plans, args.output)
