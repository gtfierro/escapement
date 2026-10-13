"""Numeric processing bridge for Acquirium's normalized time-series batches.

Acquirium keeps graph resolution, stream registration and its existing stores.
This module has no Acquirium/Ray dependency. Stream keys are the *resolved*
ref_uri values supplied by Acquirium, never property/point URIs.
"""
from __future__ import annotations

import math
from pathlib import Path
import threading
from typing import Any, Mapping, Sequence

import polars as pl
import pyarrow as pa
import pyarrow.compute as pc

from . import ClosedError, Engine, Mutation, Plan, Processor, Receipt, Snapshot


def bindings_from_frame(
    *,
    selection: str,
    revision: str,
    frame: pl.DataFrame,
    valid_from_ns: int,
    valid_to_ns: int | None = None,
    context_columns: Sequence[str] = (),
) -> dict[str, Any]:
    """Freeze one selection's resolved stream/group/role rows as plan bindings.

    Acquirium runs the selection's query; the core only sees this result, under
    the selection handle. ``revision`` names the resolution, e.g. a graph
    source version. Rename ref_uri to stream and entity/alias columns to
    group/role beforehand. Bounds apply to all rows and are half-open in event
    time. An empty frame keeps the handle declared so a later resolution can add
    memberships. Rust validates/deduplicates these when the plan is activated.
    """
    required = {"stream", "group", "role", *context_columns}
    if not required.issubset(frame.columns):
        raise ValueError(f"missing binding columns: {sorted(required - set(frame.columns))}")
    _timestamp_bound(valid_from_ns)
    if valid_to_ns is not None:
        _timestamp_bound(valid_to_ns)
        if valid_to_ns <= valid_from_ns:
            raise ValueError("membership end must be after start")

    memberships = []
    for row in frame.iter_rows(named=True):
        for column in ("stream", "group", "role"):
            if not isinstance(row[column], str) or not row[column]:
                raise ValueError(f"binding {column} must be a nonempty string")
        context = {}
        for column in context_columns:
            if row[column] is not None:
                context[column] = str(row[column])
        memberships.append({
            "selection": selection,
            "stream": row["stream"],
            "group": row["group"],
            "role": row["role"],
            "valid_from": valid_from_ns,
            "valid_to": valid_to_ns,
            "context": context,
        })
    return {"selections": {selection: revision}, "memberships": memberships}


def _require_sample_zero(rows: Sequence[Any]) -> None:
    if any(row.sample_key != 0 for row in rows):
        raise ValueError("Acquirium time-series queries require sample_key=0")


def _timestamp_bound(value: int) -> None:
    if isinstance(value, bool) or not isinstance(value, int) or not -(2**63) <= value < 2**63:
        raise ValueError("timestamp bounds must be signed 64-bit UTC nanoseconds")


class AcquiriumProcessor:
    """Own one persistent core and its Rust background driver.

    Admission returns a durable receipt; wait() observes publication or surfaces
    a paused operator failure. Context exit drains on success; on an exception it
    stops after the current epoch and leaves pending work durable for restart.
    """

    def __init__(
        self,
        database: str | Path,
        *,
        interval: float = 0.05,
        workers: int = 4,
        epoch_requests: int = 128,
        max_pending_requests: int = 10_000,
        report_capacity: int = 0,
    ) -> None:
        self._gate = threading.Lock()
        self._closed = False
        self._engine = Engine(
            database, workers=workers, epoch_requests=epoch_requests,
            max_pending_requests=max_pending_requests,
        )
        try:
            self._processor = self._engine.start(interval=interval, report_capacity=report_capacity)
        except BaseException:
            self._engine.close()
            raise

    def _ensure_open(self) -> None:
        if self._closed:
            raise ClosedError("Acquirium processor is closed")

    def activate(self, request_id: str, plan: Plan | Mapping[str, Any]) -> Receipt:
        """Deploy the complete dataflow, including all retained operators."""
        with self._gate:
            self._ensure_open()
            receipt = self._engine.activate(request_id, plan)
            self._processor.wake()
            return receipt

    def ingest_arrow(self, source_id: str, request_id: str, table: pa.Table | pa.RecordBatch) -> Receipt:
        """Accept normalized numeric (ref_uri, ts, value, value_kind) Arrow rows."""
        if table.num_rows > 10_000:
            raise ValueError("split input into batches of at most 10,000 rows")
        return self.ingest_frame(source_id, request_id, pl.from_arrow(table))

    def ingest_frame(self, source_id: str, request_id: str, frame: pl.DataFrame) -> Receipt:
        """Accept Manager's normalized frame, including Object-typed values.

        All rows must have registered value_kind='numeric', finite non-null
        values and timezone-aware timestamps. Text/null rows fail the whole
        batch. Duplicate stream/timestamp keys keep the final row, matching
        Acquirium's store. Batches above 10,000 rows require explicit splitting
        with stable request IDs; this method never partly accepts a batch.
        """
        required = {"ref_uri", "ts", "value", "value_kind"}
        if not required.issubset(frame.columns):
            raise ValueError(f"missing input columns: {sorted(required - set(frame.columns))}")
        if frame.height > 10_000:
            raise ValueError("split input into batches of at most 10,000 rows")
        timestamp_type = frame.schema["ts"]
        if not isinstance(timestamp_type, pl.Datetime) or timestamp_type.time_zone is None:
            raise ValueError("ts must be a timezone-aware datetime column")
        # Arrow's checked cast rejects timestamps that would overflow ns. Do not
        # round-trip through Python datetime: it would discard sub-microsecond data.
        timestamps = pc.cast(frame["ts"].to_arrow(), pa.timestamp("ns", tz="UTC"), safe=True)
        nanoseconds = pc.cast(timestamps, pa.int64()).to_pylist()
        mutations_by_key = {}
        values = frame.select("ref_uri", "value", "value_kind")
        for index, row in enumerate(values.iter_rows(named=True)):
            stream = row["ref_uri"]
            time_ns = nanoseconds[index]
            value = row["value"]
            if not isinstance(stream, str) or not stream:
                raise ValueError("ref_uri must be a nonempty resolved stream key")
            if time_ns is None:
                raise ValueError("null timestamps are unsupported")
            if row["value_kind"] != "numeric":
                raise ValueError("only registered numeric streams are supported")
            if value is None or isinstance(value, bool):
                raise ValueError("numeric values must be finite and non-null")
            try:
                value = float(value)
            except (ValueError, TypeError, OverflowError) as error:
                raise ValueError("numeric values must be finite and non-null") from error
            if not math.isfinite(value):
                raise ValueError("numeric values must be finite and non-null")
            mutations_by_key[(stream, time_ns)] = Mutation.put(stream, time_ns, value)
        # Sort after last-row-wins normalization so transport row order does not
        # change retry identity for an otherwise identical set of observations.
        mutations = [mutations_by_key[key] for key in sorted(mutations_by_key)]
        with self._gate:
            self._ensure_open()
            receipt = self._engine.ingest(source_id, request_id, mutations)
            self._processor.wake()
            return receipt

    def delete(self, source_id: str, request_id: str, *, ref_uri: str, event_time_ns: int) -> Receipt:
        """Explicit deletion; a null value is never interpreted as a deletion."""
        _timestamp_bound(event_time_ns)
        with self._gate:
            self._ensure_open()
            receipt = self._engine.ingest(
                source_id, request_id, [Mutation.delete(ref_uri, event_time_ns)]
            )
            self._processor.wake()
            return receipt

    def wait(self, receipt: Receipt, *, timeout: float = 30.0) -> Snapshot:
        processor = self._driver()
        return processor.read_after(receipt, timeout=timeout)

    def _driver(self) -> Processor:
        with self._gate:
            self._ensure_open()
            return self._processor

    def status(self) -> dict[str, Any]:
        """Backlog/frontiers, running state, last epoch report and paused error."""
        return self._driver().status()

    def clock_ns(self) -> int:
        """Monotonic ns since this processor started, shared with timing reports."""
        return self._driver().clock_ns()

    def take_reports(self) -> list[dict[str, Any]]:
        """Drain optional bounded epoch timings; enable report_capacity on open.

        These reports are volatile diagnostics, not a durable processing feed.
        status()['stats']['reports_dropped'] detects consumers falling behind.
        """
        return self._driver().take_reports()

    def retry(self) -> None:
        """Resume the same prefix after repairing its function or environment."""
        self._driver().retry()

    def snapshot(self) -> Snapshot:
        with self._gate:
            self._ensure_open()
            return self._engine.snapshot()

    def changes(self, *, epoch: int = 0, ordinal: int = 0, limit: int = 1000) -> list[dict[str, Any]]:
        """Signed source/derived changes, exclusive of the supplied feed cursor."""
        with self._gate:
            self._ensure_open()
            return self._engine.changes(epoch=epoch, ordinal=ordinal, limit=limit)

    def epochs(self, *, epoch: int = 0, limit: int = 1000) -> list[dict[str, Any]]:
        """Provenance records of epochs published after ``epoch``, oldest first."""
        with self._gate:
            self._ensure_open()
            return self._engine.epochs(epoch=epoch, limit=limit)

    def explain(self, ref_uri: str, event_time_ns: int, *, epoch: int | None = None) -> dict[str, Any] | None:
        """Recompute the inputs behind one reading as of an epoch (default: latest)."""
        with self._gate:
            self._ensure_open()
            return self._engine.explain(ref_uri, event_time_ns, epoch=epoch)

    def timeseries(
        self, ref_uri: str, *, start_ns: int | None = None, end_ns: int | None = None,
        limit: int = 10_000, descending: bool = False, snapshot: Snapshot | None = None,
        epoch: int | None = None,
    ) -> pa.Table:
        """Read [start_ns, end_ns) into UTC-ns Arrow (ref_uri, ts, value).

        By default reads the latest epoch. ``snapshot`` pins one in-memory epoch
        across several stream queries; ``epoch`` reads any published epoch from
        history instead. Acquirium streams have sample_key=0. Use the native
        query API for outputs with multiple sample keys or quality/revision fields.
        """
        self._ensure_open()
        if snapshot is not None and epoch is not None:
            raise ValueError("pass either snapshot or epoch, not both")
        if epoch is not None:
            with self._gate:
                self._ensure_open()
                rows = self._engine.query(ref_uri, start=start_ns, end=end_ns, epoch=epoch,
                                          limit=limit, descending=descending)
        else:
            snapshot = snapshot or self.snapshot()
            rows = snapshot.query(ref_uri, start=start_ns, end=end_ns, limit=limit, descending=descending)
        _require_sample_zero(rows)
        return pa.table({
            "ref_uri": pa.array([row.stream for row in rows], type=pa.string()),
            "ts": pa.array([row.event_time_ns for row in rows], type=pa.timestamp("ns", tz="UTC")),
            "value": pa.array([row.value for row in rows], type=pa.float64()),
        })

    def versions(
        self, ref_uri: str, *, start_ns: int | None = None, end_ns: int | None = None,
        limit: int = 10_000,
    ) -> pa.Table:
        """Every version of [start_ns, end_ns) as Arrow, oldest first per timestamp.

        Columns: ref_uri, ts, value, quality, revision, since_epoch and
        until_epoch (exclusive; null while current). Corrections appear as a
        closed version followed by its replacement; deletions only close one.
        """
        with self._gate:
            self._ensure_open()
            rows = self._engine.versions(ref_uri, start=start_ns, end=end_ns, limit=limit)
        _require_sample_zero(rows)
        return pa.table({
            "ref_uri": pa.array([row.stream for row in rows], type=pa.string()),
            "ts": pa.array([row.event_time_ns for row in rows], type=pa.timestamp("ns", tz="UTC")),
            "value": pa.array([row.value for row in rows], type=pa.float64()),
            "quality": pa.array([row.quality for row in rows], type=pa.uint32()),
            "revision": pa.array([row.revision for row in rows], type=pa.uint64()),
            "since_epoch": pa.array([row.since_epoch for row in rows], type=pa.uint64()),
            "until_epoch": pa.array([row.until_epoch for row in rows], type=pa.uint64()),
        })

    def close(self, *, drain: bool = True) -> None:
        # Serialize shutdown against admission. All requests accepted through
        # this adapter before closure are included in the driver's drain cut.
        with self._gate:
            if self._closed:
                return
            self._closed = True
            try:
                self._processor.stop(drain=drain)
            finally:
                self._engine.close()
                # Processor retains the Engine Arc even after stop; release it
                # before callers attempt to reopen the same database.
                self._processor = None

    def __enter__(self) -> AcquiriumProcessor:
        self._ensure_open()
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        self.close(drain=exc_type is None)
