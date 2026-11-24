"""Python bindings for the Escapement epoch engine."""

import json
import os
import sys
from importlib.machinery import PathFinder
from pathlib import Path

from ._next import (
    Batches,
    Capacity,
    Closed,
    EscapementError,
    Fault,
    NativeEngine,
    NotFound,
    Receipt,
    Refused,
    Snapshot,
    Timeout,
)

__all__ = [
    "Batches", "Capacity", "Closed", "Engine", "EscapementError", "Fault",
    "NotFound", "Receipt", "Refused", "Snapshot", "Timeout",
]


def _plan_text(plan):
    if isinstance(plan, str):
        return plan
    if not isinstance(plan, dict):
        raise Refused("plan must be a dictionary or JSON text")
    try:
        return json.dumps(plan, allow_nan=False)
    except (ValueError, TypeError) as cause:
        raise Refused(f"plan is not valid JSON: {cause}") from cause


def _capture(name, digest, paths):
    # PathFinder finds a module without importing the parent packages. The
    # isolated workers import parents in the usual way when loading it.
    prefix = ""
    search = paths
    spec = None
    for part in name.split("."):
        prefix = f"{prefix}.{part}" if prefix else part
        spec = PathFinder.find_spec(prefix, search)
        if spec is None or (prefix != name and spec.submodule_search_locations is None):
            raise Refused(f"cannot find Python module {name!r}")
        search = spec.submodule_search_locations
    if not spec or not spec.origin or not spec.origin.endswith(".py"):
        raise Refused(f"module {name!r} must have a Python source file")
    file = Path(spec.origin).absolute()
    try:
        source = file.read_bytes()
    except OSError as cause:
        raise Refused(f"cannot read module {name!r} from {file}: {cause}") from cause
    return (name, digest, str(file), spec.submodule_search_locations is not None, source)


class Engine:
    """Writers, the background epoch driver, and pinned snapshot queries."""

    def __init__(self, inner, paths):
        self._inner = inner
        self._paths = paths

    @classmethod
    def open(
        cls,
        target,
        *,
        python=None,
        workers=4,
        refresh_workers=1,
        schema=None,
        module_paths=None,
        epoch_requests=128,
        max_pending=10_000,
        max_request_rows=10_000,
        batch_rows=65_536,
        refresh_interval=1.0,
    ):
        """Open a DuckDB path or PostgreSQL URL and start both workers."""
        paths = [os.path.abspath(path or ".") for path in (
            sys.path if module_paths is None else module_paths
        )]
        inner = NativeEngine.open(
            os.fspath(target), schema=schema, python=python or sys.executable,
            paths=paths, workers=workers, refresh_workers=refresh_workers,
            epoch_requests=epoch_requests, max_pending=max_pending,
            max_request_rows=max_request_rows, batch_rows=batch_rows,
            refresh_interval=refresh_interval,
        )
        return cls(inner, paths)

    def write(self, source, request_id, rows=None, *, deletes=None):
        """Admit Arrow rows and optional (stream, start, end) range deletes."""
        return self._inner.write(source, request_id, rows, deletes=deletes)

    def activate(self, request_id, plan, *, source="admin"):
        """Admit a plan and preserve the bytes of function modules it names."""
        text = _plan_text(plan)
        modules = [
            _capture(name, digest, self._paths)
            for name, digest in self._inner.missing_modules(text)
        ]
        return self._inner.activate(source, request_id, text, modules)

    def retry(self, request_id, instances=None, *, source="admin"):
        """Admit a retry for (template, instance) pairs, or for all failures."""
        return self._inner.retry(request_id, instances, source=source)

    def snapshot(self, epoch=None, *, after=None, timeout=30.0):
        """Get the latest epoch, a particular epoch, or a receipt's epoch."""
        return self._inner.snapshot(epoch, after=after, timeout=timeout)

    def preview(self, plan):
        """Count the direct work an activation may cause."""
        return self._inner.preview(_plan_text(plan))

    def status(self):
        """Return publication, admission, and refresh status."""
        return self._inner.status()

    def epochs(self, after=0, limit=1000):
        """Read the records of published epochs after a cursor."""
        return self._inner.epochs(after, limit)

    def epochs_of(self, receipts):
        """Get the publishing epoch of each receipt, if applied."""
        return self._inner.epochs_of(receipts)

    def prune(self, before):
        """Advance retention as far as the engine safely can."""
        return self._inner.prune(before)

    def close(self, *, drain=True):
        """Stop the background workers, optionally applying queued requests."""
        self._inner.close(drain=drain)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close(drain=exc_type is None)
