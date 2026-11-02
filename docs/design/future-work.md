# Decisions and future work

This page records why the engine is built the way it is, and the contracts that
planned extensions must keep. The [semantic core](../../CORE.md) defines the
current model; the [concepts chapters](../concepts/model.md) and the
[Python API](../reference/api.md) describe what exists today.

## Why an in-house engine

The primary workload is arbitrary Python over declared windows, with corrections,
metadata-driven selection, and atomic publication. Dependency tracking, bounded
repair and atomic visibility mattered more than a general incremental SQL
compiler. Window recomputation is incremental in the affected region, not
necessarily in the number of changed rows.

These were architectural judgments from project sources in October 2026, not
benchmark results:

| Candidate | Role considered | Decision |
| --- | --- | --- |
| Small Rust engine (this project) | Metadata-driven inputs, Python execution, historical repair, atomic publication | Chosen |
| Feldera `dbsp` crate | Native relational delta operators, maintained aggregates | Deferred; Python UDFs would still need a separate path |
| Full Feldera platform | SQL-first continuous analytics | Strong if SQL becomes the main authoring model; a larger compiler and deployment commitment. Checkpointing is documented as Enterprise-only |
| Timely/Differential Dataflow | General incremental and iterative computation | Viable, but more machinery than needed |
| Materialize | Continuous SQL database | Not embeddable; BSL-licensed |
| duckDBSP, OpenIVM | Experimental DuckDB incremental view maintenance | Track, do not depend on |
| Redpanda, Redpanda Connect | Durable transport and ingestion pipelines | Useful at the edge; no materialization semantics |

Confirmed requirements: a single-node service with an embeddable Rust core and
Python bindings; arbitrary Python/Polars transforms; retained history with
corrections; flexible latency with defined semantics and resource bounds. Stream
counts, rates and history size were unknown, so no throughput target is claimed.

## Rolling windows

Implemented as `Window::Rolling`; see [windows and groups](../concepts/windows.md#rolling-windows).
A rolling operator emits on a grid `t = origin + k·step` with inclusive input
support `[t−L, t+A]` (lookback `L`, lookahead `A`). Its affected-group method
follows from that geometry:

- A dirty input range `[a, b)` affects grid outputs in `[a−A, b+L)`.
- Evaluating outputs `[u, v)` needs input context `[u−L, v+A)`, filtered per output
  by the inclusive support. Transform authors must configure Polars/SQL closure to
  match; never infer it from a library default.
- Dependency bounds compose through the DAG: a window of length `L` feeding one of
  length `M` spreads a correction across `L+M`.
- The affected set must include existing output keys, so emptied groups are cleared.

Example: with a ten-minute lookback, no lookahead and a one-minute grid, a noon
correction affects outputs 12:00 through 12:10, which need input from 11:50
through 12:10. Fixed buckets stay half-open: an event at 10:05 belongs to the 10:05
bucket.

Related rules for later operators:

- **Alignment.** Exact timestamps, fixed buckets, and
  [as-of inputs](../concepts/windows.md#as-of-inputs) with a finite maximum
  age. Unbounded forward fill and interpolation without neighbor bounds are
  rejected. Recursive state is carried by
  [sequential operators](../concepts/sequential.md), whose state is their
  previous output.
- **Clock-driven outputs.** A missing-data detector must emit without new readings.
  Advance an output horizon through a durable control event, never an unrecorded
  `now()` inside Python.
- **Missingness** is declared per operator: omit output, emit null with quality,
  or fail the group. Weighting by sensor versus by sample belongs to the function.

## Streams, units and conflicts

Stream schemas and units are not registered yet; values are Float64 or text with
UInt32 quality, and functions interpret units. Registration should declare schema, unit
and conflict policy per stream, check units before execution under a versioned
conversion policy, and block on unknown or incompatible units.

Conflicts use last accepted write. A per-stream producer-revision policy would make
an older revision a no-op and reject conflicting content at the same revision.
Arrival-order independence only holds for the same resolved input relation.

## Tiered history

The current store keeps all history in DuckDB. Moving old data to S3/Parquet, then
PostgreSQL, must keep the logical relation unchanged: tier movement produces no
logical change and no derived output.

- **Read interface.** `scan(streams, event_range, snapshot, limits)` returns ordered
  Arrow batches; functions never see where data lives.
- **Version resolution.** For each key, take the highest revision visible at the
  snapshot across local rows and active segments, deduplicate identical copies,
  then apply deletions. Apply value filters only after resolution, or a filtered
  newer value exposes an older one. Conflicting content for one key and revision is
  corruption.
- **Archive handoff.** Select exact immutable local versions at a pinned revision;
  write Parquet to new object keys (or PostgreSQL rows under new segment IDs) and
  verify checksum and count; then activate the manifest entry locally and mark
  those versions reclaimable. Reclaim only when no pinned reader needs them.
  Upload-before-activation makes interrupted uploads harmless orphans; never build
  manifests from bucket listings.
- **Corrections to archived data** commit locally at once and repair by fetching
  only the affected segments and dependency context.
- **Retention is not archival.** Deleting history removes recomputation capability
  and must be reported, and repairs that need deleted context are refused. `explain`
  likewise reaches back only as far as the change feed is kept. DuckDB reclaims
  deleted rows only in unindexed tables, so feed retention should drop whole
  epoch-range segments rather than delete rows.
- **Failures.** An unavailable archive read keeps work pending with a visible
  error; it never becomes an empty series. Archive placement does not protect the
  local database against disk loss; back up the catalog, plans and recent data
  separately.

## Completeness and latency

Results are provisional: late readings revise them. Event-time completeness is
separate from processing freshness. A watermark is a declared expectation of
completeness, combined conservatively across inputs, and never a reason to drop
an accepted correction. Useful output statuses are provisional,
stable-under-policy, repair-pending, blocked and unavailable-history.

No completion-latency bound exists for arbitrary Python or overload. Report queue
age, execution time and end-to-end latency separately:
`update delay = coalescing + queueing + archive fetch + execution + durable commit`.

## Definition upgrades and artifacts

Operator versions are immutable, and an activation rebuilds redefined operators
over all retained history. A gentler upgrade path would build a shadow output
generation, catch up to a captured frontier, then switch atomically. A prospective
code change must record its event-time boundary rather than silently mixing
algorithms in history. Python functions are pinned by module digest only; imported
helpers, package versions and model files should become digest-addressed artifact
bundles.

## Other extensions

- **SQL operators** over the same bounded group inputs, executed by DuckDB:
  affected-group recomputation, not unrestricted continuous SQL.
- **Native maintained aggregates.** Recomputing a dense rolling window reads about
  `r·W/p` rows per second (rate, width, refresh period); a large `W/p` is the signal
  to add incremental sums, counts and means under the same change equation.
- **Vectorized sequential Python functions**, which take a run's starting
  state and all its windows at once, so a cheap filter such as an
  exponentially weighted mean can be one NumPy scan instead of a call per
  window. The engine would compare every result rather than stop early.
- **Repairs that stop within a tolerance.** A filter with a long time
  constant forgets a correction more slowly than floating point rounds it
  away, so its repair runs to the next reset. Stopping once results are within
  a declared tolerance would bound it, at the cost of results that depend on
  the order corrections arrived in.
- **Interpolated as-of inputs**, reading the readings on both sides of a
  group's timestamp within a maximum gap, for a slow sensor whose value
  between readings is better estimated than carried forward.
- **Native functions with as-of inputs**, such as a scale by the latest gain,
  which need the native functions to tell their roles apart.
- **Independent component commits**, so a slow repair does not delay unrelated live
  outputs; see the [semantic core](../../CORE.md).
