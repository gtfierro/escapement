"""Resolve a source snapshot across immutable files and native DuckDB tables.

The caller holds a read transaction from metadata lookup through result
consumption and keeps its generation's files pinned. Intervals in active
and segments are disjoint across tiers. The benchmark uses a single
maintenance writer. Staged files and their stream ranges become visible
together with the switch away from the old physical generation.
"""
import segment_index as index


FIELDS = "stream,event_time,value,text,since"
KEYS = "stream,event_time"


def base(db, lo, hi, streams=None):
    """Return the settled relation and counts of selected files and tables.

    None requests all streams. Empty lists request none. All predicates
    are repeated at the scan, since an index entry can cover extra rows.
    """
    lo, hi = int(lo), int(hi)
    empty = "(SELECT * FROM changes WHERE false)"
    if lo >= hi or (streams is not None and not streams):
        return empty, 0, 0
    overlap = f"lo < {hi} AND hi > {lo}"
    predicate = f"event_time >= {lo} AND event_time < {hi}"
    tables = db.execute(f"SELECT lo FROM active WHERE {overlap} ORDER BY lo").fetchall()
    possible = db.execute(
        f"SELECT path FROM segments WHERE kind='sources' AND {overlap} ORDER BY lo,file_id"
    ).fetchall()
    paths = [path for path, in possible]
    if streams is not None:
        ids = ",".join(str(int(s)) for s in streams)
        predicate += f" AND stream IN ({ids})"
        if paths:
            hits = index.candidates(db, "sources", lo, hi, streams)
            paths = list(dict.fromkeys(hit[0] for hit in hits))
    scans = [f"SELECT * FROM hot_{a} WHERE {predicate}" for a, in tables]
    if paths:
        scans.append(f"SELECT * FROM {index.relation(paths)} WHERE {predicate}")
    relation = "(" + " UNION ALL ".join(scans) + ")" if scans else empty
    return relation, len(paths), len(tables)


def snapshot(db, lo, hi, streams, epoch):
    """Resolve corrected, deleted and reinstated values at a retained epoch.

    A correction may introduce a key absent from every indexed file.
    Check the log independently of file membership. NULL in both payload
    fields denotes deletion. One version per key per epoch is assumed.
    """
    settled, files, tables = base(db, lo, hi, streams)
    if lo >= hi or (streams is not None and not streams):
        return settled, files, tables
    pred = f"event_time >= {int(lo)} AND event_time < {int(hi)} AND since <= {int(epoch)}"
    if streams is not None:
        pred += " AND stream IN (" + ",".join(str(int(s)) for s in streams) + ")"
    versions = f"SELECT * FROM {settled} WHERE since <= {int(epoch)}"
    historical = f"SELECT {FIELDS} FROM history WHERE {pred} AND ends > {int(epoch)}"
    delta = f"SELECT * FROM changes WHERE {pred}"
    # Skip the anti join on clean windows. This decision is valid only in
    # the same transaction that reads the selected generation and log.
    old, changed = db.execute(f"SELECT EXISTS({historical}), EXISTS({delta})").fetchall()[0]
    if old:
        versions += " UNION ALL " + historical
    if not changed:
        return f"({versions})", files, tables
    result = f"""(WITH updates AS MATERIALIZED (
        {delta} QUALIFY row_number() OVER (
            PARTITION BY {KEYS} ORDER BY since DESC
        )=1
    )
    SELECT r.* FROM ({versions}) r ANTI JOIN updates USING({KEYS})
    UNION ALL SELECT * FROM updates WHERE value IS NOT NULL OR text IS NOT NULL)"""
    return result, files, tables


def seal(db, lo, hi, staged):
    """Replace one whole native span with staged files in a single transaction.

    The caller freezes settled writes to this span while preparing the
    replacement. Concurrent appends go to the separate change log, which
    survives the swap untouched. Readers keep the old table via DuckDB
    transaction snapshots. The caller owns cleanup of unpublished files.
    """
    lo, hi = int(lo), int(hi)
    db.execute("BEGIN")
    try:
        if db.execute(f"SELECT hi FROM active WHERE lo={lo}").fetchall() != [(hi,)]:
            raise ValueError("the native interval has changed")
        size = db.execute(f"SELECT count(*) FROM hot_{lo}").fetchall()[0][0]
        for stmt in staged:
            db.execute(stmt)
        extent = db.execute(f"""
            SELECT coalesce(sum(n),0), bool_and(lo={lo} AND hi={hi})
            FROM segments WHERE kind='sources' AND lo<{hi} AND hi>{lo}
        """).fetchall()[0]
        if extent[0] != size or (size and not extent[1]):
            raise ValueError("staged span has inconsistent size or bounds")
        db.execute(f"DROP TABLE hot_{lo}")
        db.execute(f"DELETE FROM active WHERE lo={lo}")
        db.execute("UPDATE generations SET v=v+1")
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise
