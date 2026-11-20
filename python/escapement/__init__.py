"""Embedded Rust engine with small, typed helpers for dataflow declarations.

Engine, mutations, receipts and snapshots are native PyO3 objects. The frozen
dataclasses below only construct declarations; Rust validates and executes them.
"""
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping, Sequence

from ._native import (
    BusyError, CapacityError, ClosedError, Engine, EngineError, ExecutionError,
    Mutation, PendingError, Processor, Reading, Receipt, RetryConflictError, Snapshot, Version,
    ValidationError, __version__, artifact_digest, build_info,
)
from .functions import (
    SCHEMA, emit, emit_windows, empty, previous_outputs, previous_rows, previous_value, same_period,
)


@dataclass(frozen=True)
class Input:
    """One input stream of an operator, valid over [valid_from, valid_to) in event time.

    ``role`` is the name the function sees the stream's rows under. Omitted
    bounds are unbounded. An integrator builds these lists, e.g. from a metadata
    query; the core never runs the query.
    """
    stream: str
    role: str
    valid_from: int | None = None
    valid_to: int | None = None
    context: Mapping[str, str] | None = None

    def to_dict(self) -> dict[str, Any]:
        item: dict[str, Any] = {"stream": self.stream, "role": self.role,
                                "valid_to": self.valid_to, "context": dict(self.context or {})}
        if self.valid_from is not None:
            item["valid_from"] = self.valid_from
        return item


@dataclass(frozen=True)
class FixedBucket:
    """Half-open UTC buckets, emitting at bucket start."""
    width_ns: int
    origin_ns: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {"kind": "fixed", "width_ns": self.width_ns, "origin_ns": self.origin_ns}


@dataclass(frozen=True)
class Rolling:
    """Overlapping windows on the grid ``origin_ns + k * step_ns``.

    The group at ``t`` reads the inclusive span ``[t - lookback_ns,
    t + lookahead_ns]`` and emits at ``t``. A correction at ``x`` repairs every
    group from ``x - lookahead_ns`` through ``x + lookback_ns``.
    """
    lookback_ns: int
    step_ns: int
    lookahead_ns: int = 0
    origin_ns: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {"kind": "rolling", "step_ns": self.step_ns, "origin_ns": self.origin_ns,
                "lookback_ns": self.lookback_ns, "lookahead_ns": self.lookahead_ns}


@dataclass(frozen=True)
class Pointwise:
    """Read inputs and emit outputs at the same event timestamp."""

    def to_dict(self) -> dict[str, Any]:
        return {"kind": "pointwise"}


@dataclass(frozen=True)
class PythonFunction:
    """Pure function identified by immutable module bytes and entrypoint.

    Warm processes may retain immutable models and transparent caches. Results
    must be independent of invocation order, replica choice, and process lifetime.
    Editing the module requires redeploy. Helpers/dependencies still use the
    configured shared interpreter; this is not a hermetic bundle descriptor.

    With ``batch=True`` the entrypoint is called once per job with every
    affected window's rows, tagged by a ``window_ns`` column, and ``context``
    lists the windows under ``"windows"``. It returns rows for all windows;
    a window it returns nothing for is retracted.

    With ``sequential=True`` the entrypoint is called once per window in
    event-time order, and ``context["previous"]`` holds the latest earlier
    window that wrote outputs: its ``window_ns``, its input ``rows`` and its
    ``outputs`` by port. That previous output is the function's state, so a
    sequential function writes what it carries forward, a running total or a
    model's parameters, as outputs. ``previous`` is absent for the first
    window. A function cannot be both batch and sequential.
    """
    path: str
    sha256: str
    entrypoint: str
    batch: bool = False
    sequential: bool = False

    @classmethod
    def from_file(
        cls, path: str | Path, entrypoint: str, *, batch: bool = False, sequential: bool = False
    ) -> "PythonFunction":
        path = Path(path).resolve()
        return cls(str(path), artifact_digest(path.read_bytes()), entrypoint, batch, sequential)

    def to_dict(self) -> dict[str, Any]:
        function = {"kind": "python", "path": self.path,
                    "sha256": self.sha256, "entrypoint": self.entrypoint}
        if self.batch:
            function["batch"] = True
        if self.sequential:
            function["sequential"] = True
        return function


@dataclass(frozen=True)
class Native:
    """A built-in function writing one value per window to ``port``.

    ``mean``, ``sum``, ``max``, ``min`` and ``count`` read every input row in
    the window, and produce nothing for a window with none. ``threshold``
    expects at most one row and passes its value through when it is above
    ``above``. ``per_stream`` (mean only) averages each stream first.

    ``cumulative_sum`` and ``integral`` are sequential: each window's result
    builds on the latest earlier one, and a correction repairs every later
    result it changes. ``reset``, a ``FixedBucket``, restarts them at each
    bucket boundary.
    """
    kind: str
    port: str
    above: float | None = None
    per_stream: bool = False
    per_ns: int | None = None
    reset: "FixedBucket | None" = None
    max_gap_ns: int | None = None

    @classmethod
    def mean(cls, port: str, *, per_stream: bool = False) -> "Native":
        return cls("mean", port, per_stream=per_stream)

    @classmethod
    def sum(cls, port: str) -> "Native":
        return cls("sum", port)

    @classmethod
    def max(cls, port: str) -> "Native":
        return cls("max", port)

    @classmethod
    def min(cls, port: str) -> "Native":
        return cls("min", port)

    @classmethod
    def count(cls, port: str) -> "Native":
        return cls("count", port)

    @classmethod
    def threshold(cls, port: str, above: float) -> "Native":
        return cls("threshold", port, above=above)

    @classmethod
    def cumulative_sum(cls, port: str, *, reset: "FixedBucket | None" = None) -> "Native":
        """The running total of every number up to and including each window."""
        return cls("cumulative_sum", port, reset=reset)

    @classmethod
    def integral(cls, port: str, *, per_ns: int, reset: "FixedBucket | None" = None,
                 max_gap_ns: int | None = None) -> "Native":
        """The running trapezoidal integral of one number per pointwise window
        over event time, divided by ``per_ns``: a rate per hour integrates to
        an amount with ``per_ns`` one hour. Zero at the first reading. A step
        longer than ``max_gap_ns`` adds nothing; a step across a ``reset``
        boundary counts in the period it ends in, so period totals add up to
        the whole integral."""
        return cls("integral", port, per_ns=per_ns, reset=reset, max_gap_ns=max_gap_ns)

    def to_dict(self) -> dict[str, Any]:
        function: dict[str, Any] = {"kind": self.kind, "port": self.port}
        if self.kind == "mean":
            function["per_stream"] = self.per_stream
        if self.kind == "threshold":
            function["above"] = self.above
        if self.per_ns is not None:
            function["per_ns"] = self.per_ns
        if self.reset is not None:
            function["reset"] = {"width_ns": self.reset.width_ns, "origin_ns": self.reset.origin_ns}
        if self.max_gap_ns is not None:
            function["max_gap_ns"] = self.max_gap_ns
        return function


@dataclass(frozen=True)
class Cached:
    """Refresh on demand with at least this many milliseconds between starts."""

    every_ms: int


@dataclass(frozen=True)
class Operator:
    """A deterministic function with its inputs, window and owned outputs.

    ``(id, version)`` names the definition: window, function, outputs and
    parameters. Inputs are not part of it, so a new plan may give an operator
    new inputs under the same version; changing anything else needs a new
    version. ``parameters`` reach a Python function as ``context["parameters"]``.

    ``as_of`` maps roles to a maximum age in nanoseconds. Each input of such a
    role contributes its latest reading at or before the window's timestamp,
    no older than that, instead of the readings in the window: a parameter a
    daily refit writes, applied to every minute's readings. As-of roles create
    no windows, and need a Python function.
    """
    id: str
    inputs: Sequence[Input]
    outputs: Mapping[str, str]
    window: FixedBucket | Rolling | Pointwise
    function: PythonFunction | Native | Mapping[str, Any]
    version: str = "1"
    parameters: Mapping[str, Any] = field(default_factory=dict)
    as_of: Mapping[str, int] = field(default_factory=dict)
    cached: Cached | None = None

    def to_dict(self) -> dict[str, Any]:
        function = (self.function.to_dict() if isinstance(self.function, (PythonFunction, Native))
                    else dict(self.function))
        operator = {"id": self.id, "version": self.version,
                    "inputs": [item.to_dict() for item in self.inputs],
                    "outputs": dict(self.outputs), "window": self.window.to_dict(),
                    "function": function}
        if self.parameters:
            operator["parameters"] = dict(self.parameters)
        if self.as_of:
            operator["as_of"] = {role: {"max_age_ns": age} for role, age in self.as_of.items()}
        if self.cached is not None:
            operator["cached"] = {"every_ms": self.cached.every_ms}
        return operator


@dataclass(frozen=True)
class Plan:
    """Every operator, each with its own inputs, deployed together.

    Activate under a new immutable ID. Re-activating with changed inputs
    recomputes only the groups they affect; changed definitions are rebuilt.
    """
    id: str
    operators: Sequence[Operator]

    def to_dict(self) -> dict[str, Any]:
        return {"id": self.id, "operators": [operator.to_dict() for operator in self.operators]}


__all__ = [
    "__version__", "Engine", "Processor", "Mutation", "Receipt", "Reading", "Snapshot", "Version", "Plan", "Operator",
    "Input", "FixedBucket", "Rolling", "Pointwise", "PythonFunction", "Native", "Cached",
    "SCHEMA", "emit", "emit_windows", "empty", "previous_outputs", "previous_rows", "previous_value",
    "same_period",
    "artifact_digest", "build_info", "EngineError", "ValidationError",
    "RetryConflictError", "PendingError", "CapacityError", "BusyError",
    "ExecutionError", "ClosedError",
]
