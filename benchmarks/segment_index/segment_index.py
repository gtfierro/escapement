"""Index immutable Parquet segments in the DuckDB manifest transaction.

Each stream occupies a contiguous run in a file sorted by stream and
event time. The inclusive group bounds describe that run conservatively.
Readers still filter individual rows and overlay changes at their epoch.
The caller pins the file generation until the scan has finished.
"""


def initialize(db):
    """Extend a fresh, empty segments(kind,lo,hi,path,n) manifest."""
    if db.execute("SELECT count(*) FROM segments").fetchall() != [(0,)]:
        raise ValueError("existing files must be indexed before publication")
    db.execute("""
        CREATE SEQUENCE segment_number;
        ALTER TABLE segments ADD COLUMN file_id BIGINT;
        CREATE TABLE stream_ranges(
            file_id BIGINT, stream INTEGER, first_time BIGINT, last_time BIGINT,
            n BIGINT, first_group INTEGER, last_group INTEGER
        )
    """)


def literal(path):
    """Quote a path for COPY and for the literal list read_parquet binds."""
    return "'" + str(path).replace("'", "''") + "'"


def stage(db, kind, lo, hi, path, count):
    """Prepare a synced file privately and return SQL for its publication.

    Run the SQL once on this connection inside the transaction publishing
    the manifest and load marker. Roll back on failure and discard any
    unpublished files after recovery. Sequence gaps are harmless.
    """
    file_id = db.execute("SELECT nextval('segment_number')").fetchall()[0][0]
    temp = f"prepared_{file_id}"
    # A writer may flush a short group anywhere. Accumulate actual lengths
    # to translate the two zero-based row ordinals into group numbers.
    db.execute(f"""
        CREATE TEMP TABLE {temp} AS
        WITH boundaries AS MATERIALIZED (
            SELECT row_group_id AS g,
                   sum(row_group_num_rows) OVER (ORDER BY row_group_id)
                     - row_group_num_rows AS start_row
            FROM parquet_metadata({literal(path)}) WHERE path_in_schema='stream'
        ), runs AS (
            SELECT stream, min(event_time) AS first_time, max(event_time) AS last_time,
                   count(*) AS n, min(file_row_number) AS head, max(file_row_number) AS tail
            FROM read_parquet({literal(path)}, file_row_number=true)
            GROUP BY stream
        )
        SELECT stream, first_time, last_time, n, a.g AS first_group, b.g AS last_group
        FROM runs r ASOF JOIN boundaries a ON r.head >= a.start_row
                    ASOF JOIN boundaries b ON r.tail >= b.start_row
        ORDER BY stream
    """)
    # A missing metadata column must never turn a nonempty file into an
    # empty match. Check the half-open manifest bounds before publication.
    size, valid = db.execute(f"""
        SELECT coalesce(sum(n),0), bool_and(first_time >= {int(lo)} AND last_time < {int(hi)})
        FROM {temp}
    """).fetchall()[0]
    if size != count or (size and not valid):
        db.execute(f"DROP TABLE {temp}")
        raise ValueError(f"inconsistent segment {path}")
    return f"""
        INSERT INTO segments VALUES ({literal(kind)}, {int(lo)}, {int(hi)},
                                     {literal(path)}, {int(count)}, {file_id});
        INSERT INTO stream_ranges SELECT {file_id}, * FROM {temp};
        DROP TABLE {temp}
    """


def retire(file_id):
    """Remove both references atomically inside the caller's transaction.

    The old file stays on disk until every pinned reader releases it.
    """
    return f"""
        DELETE FROM stream_ranges WHERE file_id={int(file_id)};
        DELETE FROM segments WHERE file_id={int(file_id)}
    """


def candidates(db, kind, lo, hi, streams, *, latest=False):
    """Return matching paths with inclusive group ranges for each stream.

    An empty stream list matches nothing. For latest across all settled
    time, select every file tied at the maximum timestamp. A time cutoff,
    tombstones or an overlay can uncover earlier rows, so those reads must
    use the ordinary overlap lookup and resolve visibility separately.
    """
    if not streams or hi <= lo:
        return []
    if latest and (lo != 0 or hi != 2**63-1):
        raise ValueError("latest requires the complete nonnegative time domain")
    ids = ",".join(str(int(i)) for i in streams)
    top = "QUALIFY last_time=max(last_time) OVER (PARTITION BY stream)" if latest else ""
    return db.execute(f"""
        SELECT path, stream, first_group, last_group, last_time
        FROM segments JOIN stream_ranges USING(file_id)
        WHERE kind={literal(kind)} AND lo<{int(hi)} AND hi>{int(lo)}
          AND first_time<{int(hi)} AND last_time>={int(lo)} AND stream IN ({ids})
        {top}
        ORDER BY lo, file_id, stream
    """).fetchall()


def relation(paths):
    """Scan only manifest-selected files, preserving the empty result schema."""
    if not paths:
        return "(SELECT * FROM deltas WHERE false)"
    return "read_parquet([" + ",".join(map(literal, paths)) + "])"


def partitions(ranges):
    """Group files sharing a stream predicate so missing streams cost no scans.

    A stream inside a row group's minimum and maximum can still be absent.
    Intersecting requested IDs with each file's membership before binding
    the scan removes these false positives. Many distinct subsets may make
    separate SQL branches more expensive than the groups they save.
    """
    by_path = {}
    for path, stream, *_ in ranges:
        by_path.setdefault(path, []).append(stream)
    by_ids = {}
    for path, ids in by_path.items():
        by_ids.setdefault(tuple(ids), []).append(path)
    return by_ids
