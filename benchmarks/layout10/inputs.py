"""Replay input and independent stream digests.

The archive reader uses SELECT on a read-only attachment. Only Arrow rows of
current sources cross into the engine. Segment IDs, old epochs, history,
derived outputs and queued commands never enter that admission path.
"""

from contextlib import contextmanager
from pathlib import Path
from hashlib import sha256

import pyarrow as pa
import pyarrow.compute as pc


DAY = 86_400_000_000_000
ANCHOR = 20_795 * DAY
ARCHIVE_ROWS = 1_673_230_934
BATCH = 100_000
DATA = Path("/home/gabe/data")
ARCHIVE = DATA / "eichler-2026-12-08"
DATABASE = ARCHIVE / "escapement-epoch.duckdb"
PLANS = ARCHIVE / "acq-archive-plans-ax2t65cq"
BASELINE = DATA / "escapement-step4/native-tail-2026-12-13"
TRACES = DATA / "escapement-step5/continuation-2026-12-12/full"
LOCK = DATA / "escapement-bench.lock"


def require(condition, reason):
    """Keep evidence checks active under optimized Python."""
    if not condition:
        raise ValueError(reason)


def rows(names, times, numbers, texts=None):
    """Build one write with explicit types, including all-null columns."""
    return pa.record_batch({
        "stream": pa.array(names, pa.string()),
        "time": pa.array(times, pa.int64()),
        "number": pa.array(numbers, pa.float64()),
        "text": pa.nulls(len(names), pa.string()) if texts is None else pa.array(texts, pa.string()),
    })


def synthetic(seed):
    """Generate a sparse and a dense stream across three event-time windows."""
    for window in (-168, -84, 0):
        start = ANCHOR + window * DAY
        slots = 4096 if window == -168 else 512
        names = ["fixture/dense"] * slots + ["fixture/sparse"] * 3
        times = [start + tick for tick in range(slots)] + [start - 1, start, start + 1]
        values = [float((i + seed) % 251) for i in range(slots)] + [None, -0.0, None]
        batch = rows(names, times, values, [None] * slots + ["", None, "μ"])
        yield start - 1, start + DAY, (batch,)


def live(seed, offset):
    """Return deterministic 20-key writes in sorted order, disjoint from imports."""
    return rows(
        [f"replay/live/{i:02}" for i in range(20)],
        [ANCHOR + offset] * 20,
        [float(seed + 20 * offset + i) for i in range(20)],
    )


@contextmanager
def archive_reader(path, scratch):
    """Attach a legacy database read-only and isolate all sort spill in scratch."""
    import duckdb

    with duckdb.connect(config={
        "threads": "4", "memory_limit": "6GB", "temp_directory": str(scratch),
    }) as connection:
        quoted = str(path.resolve(strict=True)).replace("'", "''")
        connection.execute(f"ATTACH '{quoted}' AS legacy (READ_ONLY)")
        read_only = connection.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name = 'legacy'"
        ).fetchall()[0]
        require(read_only == (True,), "archive did not open read-only")
        yield connection


def source_names(connection):
    """Map archive IDs to names exactly once. Reject a synthetic namespace collision."""
    items = connection.execute(
        "SELECT id, name FROM legacy.streams WHERE kind = 'source' ORDER BY id"
    ).fetchall()
    names = dict(items)
    require(names and len(names) == len(items) == len(set(names.values())), "invalid source mapping")
    require(all(not n.startswith('replay/') for n in names.values()), "replay namespace collision")
    return names


def archive_bounds(connection, aligned_days=None):
    """Plan the full import before admission, preserving the sparse prefix."""
    first, last = connection.execute(
        "SELECT min(event_time), max(event_time) FROM legacy.readings"
    ).fetchall()[0]
    require(first is not None and last < 2**63 - 1, "empty or invalid archive")
    width = 56 * DAY
    start = max((first // width + 1) * width, (2869 * 7 + 4) * DAY)
    if aligned_days is not None:
        # Round the regular shard boundaries up to the store's UTC grid.
        width = aligned_days * DAY
        start += (4 * DAY - start) % width
    return [first, *range(start, last + 1, width), last + 1]


def archive_windows(connection, names, bounds=None):
    """Sort by integer ID within a shard and map names only after sorting.

    The caller must consume a shard before requesting the next one.
    """
    if bounds is None:
        bounds = archive_bounds(connection)
    for low, high in zip(bounds, bounds[1:]):
        reader = connection.sql("""
            SELECT stream, event_time, value, text FROM legacy.readings AS r
            JOIN legacy.streams AS s ON s.id = r.stream
            WHERE s.kind = 'source' AND event_time >= ? AND event_time < ?
            ORDER BY stream, event_time
        """, params=[low, high]).to_arrow_reader(batch_size=BATCH)
        yield low, high, mapped_batches(reader, names)


def mapped_batches(reader, names):
    """Decode only distinct names from each batch and reject unknown source IDs."""
    for batch in reader:
        encoded = batch.column(0).dictionary_encode()
        labels = pa.array([names[key] for key in encoded.dictionary.to_pylist()], pa.string())
        yield rows(labels.take(encoded.indices), *batch.columns[1:])


def data_bytes(array):
    """Return only the little-endian physical bytes of this fixed-width slice."""
    size = array.type.bit_width // 8
    return memoryview(array.buffers()[1])[
        array.offset * size:(array.offset + len(array)) * size
    ]


class Digests:
    """Hash each stream in ascending time order independently of batch boundaries.

    Time, normalized numeric bits, text byte lengths and UTF-8 bytes each have
    their own SHA-256. A length of -1 denotes a numeric value. Empty text,
    nulls and zero therefore remain distinguishable. Each complete stream in
    the shard costs four hash states, regardless of its row count.
    """

    def __init__(self):
        """Start a new shard. Input is always compared with one matching read."""
        self.hashes = {}
        self.counts = {}
        self.last = {}

    def add(self, batch):
        """Accept an input or Snapshot batch. Reject bad masks and duplicate keys."""
        if not batch.num_rows:
            return
        names = pc.cast(batch.column("stream"), pa.string())
        times = pc.cast(batch.column("time"), pa.int64())
        numbers = batch.column("number")
        texts = pc.cast(batch.column("text"), pa.string())
        require(not times.null_count and not names.null_count, "missing key")
        require(pc.all(pc.xor(pc.is_null(numbers), pc.is_null(texts))).as_py(), "invalid value mask")
        numbers = pc.fill_null(numbers, 0.0)
        require(pc.all(pc.is_finite(numbers)).as_py(), "non-finite number")
        numbers = pc.if_else(pc.equal(numbers, 0), 0.0, numbers)
        lengths = pc.fill_null(pc.binary_length(texts), -1)
        runs = pc.run_end_encode(names)
        start = 0
        for name, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist()):
            count = end - start
            t = times.slice(start, count)
            require(name not in self.last or self.last[name] < t[0].as_py(), "overlapping keys")
            if count > 1:
                require(pc.all(pc.less(t[:-1], t[1:])).as_py(), "time order or duplicate key")
            self.last[name] = t[-1].as_py()
            self.counts[name] = self.counts.get(name, 0) + count
            if name not in self.hashes:
                self.hashes[name] = [sha256() for _ in range(4)]
            state = self.hashes[name]
            state[0].update(data_bytes(t))
            state[1].update(data_bytes(numbers.slice(start, count)))
            state[2].update(data_bytes(lengths.slice(start, count)))
            values = texts.slice(start, count)
            if values.null_count < count:
                # No row separator needed. The length column fixes every boundary.
                state[3].update("".join(pc.drop_null(values).to_pylist()).encode())
            start = end

    def finish(self):
        """Return ordered names, exact counts and one digest per stream."""
        return {
            name: [self.counts[name], sha256(b"".join(d.digest() for d in states)).hexdigest()]
            for name, states in sorted(self.hashes.items())
        }


def snapshot_digest(snapshot, names, low=None, high=None):
    """Consume the public Arrow stream without materializing an archive."""
    digest = Digests()
    batches = snapshot.read(names, start=low, end=high)
    with pa.RecordBatchReader.from_stream(batches) as reader:
        for batch in reader:
            digest.add(batch)
    return digest.finish()
