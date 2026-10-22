# API contracts

This page states the exact contracts of the implemented API. For a guided tour, see [Using the engine](../guide/using-the-engine.md). For the ideas behind it, see the [concepts chapters](../concepts/model.md).

The engine implements the atomic-epoch contract in [CORE.md](../../CORE.md). Every publication appends the epoch's signed source and derived changes, any activated plan, its provenance record, and the applied inbox frontier in one database transaction. Readers retain the previous complete snapshot while functions execute. Restart loads current relations (each key's current version) by replaying `changes`, and replays accepted, unapplied requests.

## Interfaces

`Engine::open(path, limits, executor)` opens one database owner. Share that `Engine` across threads with `Arc`; a second owner is rejected by a file lock, including within the same process. In-memory databases use `:memory:`. With the `postgres` cargo feature (on in the Python wheel), a `postgres://` or `postgresql://` URL opens a PostgreSQL store instead, owned through a session advisory lock; see [storage](../concepts/storage.md#postgresql). Dropping an engine releases ownership. Current schemas are versioned but migrations are not implemented.

| Method | Contract |
| --- | --- |
| `submit(source, request_id, Request)` | Durable accepted receipt, independent of application. Identical normalized payload returns its original receipt; different payload at that identity fails. |
| `preview(plan)` | What activating `plan` would do, without accepting it or running a function. Fails as `submit` would. Against the published snapshot (pending requests are not included), each operator of the plan, in dependency order, is `new`, `redefined` (history rebuilt), `rebound` (same definition, new inputs) or `unchanged`, with the groups the activation re-evaluates (including groups that read rows a redefined upstream operator clears), the input rows they read in the published snapshot, and the output rows it clears and recomputes. `downstream` marks operators reading a changed result: any further group whose inputs that recomputation changes is known only once it runs. `removed` lists dropped operators and the rows they retract; `within_limits` checks the counted work against `max_groups_per_operator` and `max_input_rows`. |
| `step()` | Processes at most `epoch_requests` accepted requests as a contiguous prefix. Returns an epoch report with per-operator executions and timings, `None` when idle, or an error with no publication. One epoch can run at a time. |
| `snapshot()` | An immutable, coherent committed epoch, including active plan and applied frontier. Owned snapshots survive subsequent commits. |
| `status()` | Durable accepted/applied frontiers, epoch and pending-request count. |
| `read_after(receipt, timeout)` | Waits for a driver to apply that receipt, then returns a committed snapshot. Does not run computation. Receipts are scoped to their database. |
| `changes(epoch, ordinal, limit)` | Exclusive ordered cursor over complete signed rows. Start with `(0,0)`. Includes source and derived changes. |
| `epochs(epoch, limit)` | Provenance of epochs after `epoch`, oldest first: applied frontier, any activated plan with its digest, and the operators that ran. Records are immutable; a consumer mirroring them stores its last epoch alongside what it wrote. |
| `query(stream, range, epoch)` | A stream's readings in a half-open event-time `Range` (with limit and order) as published by `epoch`: the latest from memory by default, any earlier epoch from history. |
| `versions(stream, range)` | Every version of the readings in a range, oldest first per key, each with `since_epoch` and `until_epoch` (exclusive; `None` while current). Corrections close one version and open the next in the same epoch; deletions only close one. |
| `explain(key, epoch)` | Why a reading held its value after an epoch (default: latest): for a derived reading, its plan, operator, group, and the exact input rows and inputs its function received. Inputs are explained the same way, at the same epoch, to walk upstream. `None` if the key had no reading. |

A caller can drive `step()` at its desired cadence or start an optional `Processor` with a shared `Arc<Engine>`. The Rust background driver processes pending work immediately at startup, polls when idle, and can be woken after submission. It pauses on failure until explicit retry, surfaces failures through its receipt wait/status APIs, and joins on shutdown with an optional drain to the accepted frontier. Only one Processor can own an engine at once; do not also call `step()` manually. Ingestion and querying can continue on other threads while it computes; both wait briefly for local transactions. `max_pending_requests` provides backpressure. The command driver remains synchronous.

```rust,no_run
use escapement_core::*;
use std::sync::Arc;

fn main() -> Result<()> {
let engine = Engine::open("sensors.duckdb", Limits::default(), Arc::new(NativeExecutor))?;
let receipt = engine.submit("gateway", "batch-1", Request::Mutations {
    mutations: vec![Mutation::Put {
        key: Key::new("urn:sensor:temperature", 1_000_000_000),
        data: Value::new(21.5),
    }],
})?;
engine.step()?;
let committed = engine.read_after(receipt, std::time::Duration::ZERO)?;
assert_eq!(committed.readings("urn:sensor:temperature").len(), 1);
Ok(())
}
```

Deploy a `Request::Activate { plan }` to materialize views. `Plan` declares operators with immutable IDs/versions, unique output-port ownership, pointwise, fixed or rolling windows, and each operator's own input list. Each `Input` names a stream, the role its rows take in the function (a label only the function reads; several inputs may share one, and a stream listed under two roles is delivered once per role), a half-open event-time validity (`valid_from` defaults to unbounded, `valid_to` to open-ended), and optional context. Cycles, conflicting ownership, overlapping inputs of one stream and role with different context, and definition-version reuse with a different window, function or outputs are rejected. Plan IDs identify immutable complete declarations. An operator's version names its definition, not its inputs: use a new plan ID for new input lists, and keep the operator versions.

Output streams are explicitly supplied stable IDs. Room-specific operator instances demonstrate derived names; automatic naming is not an API yet. Source/derived names are permanently reserved when requests are accepted, including pending activations and removed operators. This prevents direct source writes from racing an output deployment. Raw stream schemas/units are not registered yet. A value is a finite Float64 or text (`Mutation.put` takes a float or a str), with UInt32 quality; any stream may hold both, and transformation authors interpret quality and compatible units.

Source conflicts use **last accepted write**, applied in inbox order. Producer-revision arbitration is deferred. Requests reject repeated observation keys. A logical observation key is `(stream, signed UTC nanoseconds, sample_key)`; corrections retract the old complete row and insert the new one. Deleting an absent row is a no-op. Deleting the last input still evaluates and clears its previous output group. No-op writes, including writes that cancel within one epoch, retain their last material revision.

## Inputs and function contract

The core never evaluates a query. The integrator turns metadata (SPARQL, Acquirium's query DSL, anything) into each operator's input list and activates a plan carrying the lists. When metadata changes, it builds the lists again and activates a new plan. The examples resolve Turtle with rdflib ([rdf_selection.py](../../examples/rdf_selection.py)), and the Rust tests with Oxigraph; neither is a library dependency. [The fixture](../../fixtures/building.ttl) uses Brick; the kernel has no Brick-specific vocabulary.

Input validity is half-open in event time. An activation diffs the new plan against the previous one. New or redefined operators are rebuilt over observed input groups plus old output groups; removed and redefined operators' outputs are cleared. Operators with an unchanged definition evaluate incrementally: an input change re-evaluates exactly the groups whose input rows, context, or inputs changed, including history, since validity is effective time. Activation is atomic and can alter the dependency DAG. Multiple input requests or activations in one epoch resolve to its final plan; intermediate plans are not externally visible. Definitions and inputs are frozen during each computation.

Pointwise groups include all sample keys at a timestamp. Fixed buckets use floor relative to their UTC origin, including negative timestamps, with checked start/end arithmetic. Rolling windows emit on the grid `origin + k·step`; the group at `t` reads the inclusive span `[t − lookback, t + lookahead]`, saturated at the ends of time, and a reading at `x` belongs to every grid group in `[x − lookahead, x + lookback]` (possibly none, when the step exceeds the span). Steps must be positive and lookback/lookahead nonnegative. All three contracts emit rows anchored at the group timestamp. Deterministic sample keys allow one-to-many results at that timestamp. Empty declared ports retract previous output. Missing/extra ports, duplicate keys, nonfinite numbers, rows with both or neither of `value` and `text`, other nulls, and timestamps outside the group fail the epoch. There are no timer-created empty groups yet.

Native functions implement per-sensor/equal-weight means, sums, maxima, minima, counts, and thresholds over the numbers in their input, ignoring text readings; Python declares them with `Native.mean/sum/max/min/count/threshold`. `Executor` is the common pure evaluation boundary. `PythonExecutor` also dispatches native definitions; for Python it checks the module SHA256 on every invocation and exchanges Arrow IPC files with a leased subprocess. Use `artifact_digest()` when constructing a Python declaration. `Executor::evaluate_groups` receives all of an operator's affected groups for an epoch. A bounded pool reuses module imports across operators and epochs, with `timeout` per group. See [Python workers](python-workers.md) for purity, lifetime, failure, configuration, and measurement contracts.

A Python function receives `(frame, context)` and returns `{port_name: pl.DataFrame}` for **every** declared port. Input columns are `role`, `stream`, `event_time_ns`, `sample_key`, `value`, `text`, `quality`, and serialized metadata `context`; each row sets exactly one of `value` and `text`. The context envelope includes the window's timestamp (`context["window_ns"]`: the event time, bucket start, or rolling grid point in UTC nanoseconds; all extents are half-open), the window's extent (`context["window_start_ns"]`, `context["window_end_ns"]`), the operator's inputs valid in that window (`context["inputs"]`, including streams with no observations, each with `span_start_ns` and `span_end_ns`: its span within the window), the operator's typed `parameters` (`context["parameters"]`), the operator declaration (`context["operator"]`), and diagnostic execution identifiers. Output schema, where each row sets exactly one of `value` and `text`, and a numeric function may leave out `text`:

```python
{"event_time_ns": pl.Int64, "sample_key": pl.Int64,
 "value": pl.Float64, "text": pl.String, "quality": pl.UInt32}
```

`escapement.SCHEMA` is that schema. `escapement.emit(context, value, quality=0)` returns one row at the window, a number or text, or `escapement.empty()` (a retraction) when `value` is `None`; `escapement.emit_windows(frame)` builds a batch function's output from `window_ns`, `value` and optional `text` and `quality` columns.

`Operator.parameters` maps names to JSON values (numbers, strings, booleans, lists, objects). They are part of the operator's definition, so changing one rebuilds its history, and they are omitted from the serialized declaration when empty. Input `context` stays a string map: per-stream metadata from the query that produced the input.

See [the example functions](../../python/transforms.py). Functions must use only declared group inputs, input context, and immutable parameters for their semantic results. Epoch/receipt identifiers are diagnostic, and cannot be used to make an unchanged group's result vary. Hidden randomness, wall-clock reads, implicit live graph reads, network state, and global mutable state violate the contract. This is trusted code, not a security sandbox or automatic verification of Python locality. Module bytes are checked; the example runtime is pinned by `uv.lock`, while packaging a fully hermetic dependency artifact remains future work.

## Parallelism and provenance

The validated plan determines stream owners and predecessor edges, including derived streams selected through metadata. A bounded dependency-ready queue dispatches operator instances. Shared immutable sources are safe; ready tasks own disjoint output streams. Completion releases dependents even when an operator emitted no changes. No global level barrier is used. Groups within a single operator execute sequentially in this slice.

Stream partitions are persistent ordered maps, so snapshots share history and a write copies only the path to its key. Each epoch tracks the keys it changes: source mutations, outputs an activation cleared, and every operator's output writes. An operator maps the changed keys of its input streams to groups, reads only those groups' time spans, and invokes its function for them; same-epoch upstream changes reach it before it runs. The epoch's signed changes compare old and new rows at the tracked keys. Work per epoch is therefore proportional to what changed, not to history. Changed inputs are the exception: an activation that moves them scans the operator's input history once to find affected groups. Native maintained aggregates and pooled Python workers are future optimizations behind the same contract.

Provenance is recorded in the core's own terms and published through `epochs`: the plan is the structural provenance (operators, versions, each operator's inputs and outputs), and each epoch adds the operators that invoked their function with group and changed-row counts. Representing it in a graph is the integrator's choice. [provenance_graph.py](../../examples/provenance_graph.py) is a reference rdflib adapter that mirrors the feed with content-derived IRIs and keeps its cursor in the graph, so replaying after a crash rewrites identical triples. A lagging mirror never affects the running plan.

Row-level lineage is not stored. `explain` recomputes row-level inputs from the plan active at an epoch and the change feed; for the latest epoch it reads the in-memory snapshot, and for older ones it reads the `versions` view for the group's input streams and time span as of that epoch. Python artifacts are identified by digest, not stored, so reproducing an old output also needs that module. Old/new source and derived rows remain in the durable feed. Applied request payloads are deleted, retry identities rotate within `retry_window`, and the feed and history are not pruned.

## Local driver and Python client

```sh
cargo build --locked
target/debug/escapement /tmp/sensors.duckdb .venv/bin/python
```

Send one JSON command per line; responses are `{"ok":true,"result":...}` or `{"ok":false,"error":...}`. The driver supports `submit`, `step`, `snapshot`, `read_after`, `changes`, `epochs`, `query`, `versions`, and `explain`. For example:

```json
{"command":"submit","source":"gateway","request_id":"1","request":{"kind":"mutations","mutations":[{"op":"put","key":{"stream":"urn:sensor:x","time":10},"data":{"value":21.5}}]}}
{"command":"step"}
{"command":"snapshot"}
```

The [Python client](../../python/client.py) wraps this driver using the standard library. It is a synchronous local command client. Call `step()` before `read_after` in this single-command driver; it cannot publish another command while waiting for a receipt. A background network service remains deferred.

```sh
uv run python -m unittest discover -s python -p test_client.py
```

## Embedded Python with PyO3

The separate `bindings/python` Cargo workspace member depends on the Rust core. `python/escapement` supplies typed declaration helpers and type stubs; engine ownership, mutations, receipts, snapshots and readings are native PyO3 objects. The core crate itself has no Python dependency. [Maturin's mixed project configuration](https://www.maturin.rs/config.html) builds the extension as `escapement._native` during `uv sync`.

`Engine.start(interval=0.05)` returns a native background `Processor` with `status`, `wake`, `read_after`, `retry`, and `stop(drain=True)`. Its polling interval controls idle wakeups, not a hard latency bound or an event-time watermark. Keep the handle alive, then stop and release it before reopening the database. `Snapshot.query(stream, start=None, end=None, limit=10_000, descending=False)` uses ordered per-stream partitions for bounded half-open event-time reads. `Snapshot.stats(stream)` returns `{"count", "first_ns", "last_ns"}` for a stream without reading its rows, or `None` when it has no readings. The [Acquirium bridge](acquirium.md) combines these APIs with numeric Arrow/Polars batch normalization and range export.

```sh
uv sync --locked
uv run --locked python examples/demo.py
uv run --locked python -m unittest discover -s python -p test_bindings.py
```

The [commented Python demo](../../examples/demo.py) declares the same five operators and runs the same eight acceptance steps as the [commented Rust demo](../../examples/demo.rs). The sum of room temperatures is an illustrative join rather than a physical building-temperature aggregate. A minimal direct embedding needs no command-driver process:

```python
from escapement import Engine, Mutation

with Engine("sensors.duckdb") as engine:
    receipt = engine.ingest("gateway", "batch-1", [
        Mutation.put("urn:sensor:temperature", 1_000_000_000, 21.5),
    ])
    engine.step()
    snapshot = engine.read_after(receipt)
    print(snapshot.value("urn:sensor:temperature", 1_000_000_000))
```

`Engine.activate(request_id, plan)` accepts either a typed `Plan` or the Rust declaration schema as a dictionary. `Operator`, `Input`, `FixedBucket`, `Rolling`, `Pointwise`, and `PythonFunction.from_file` are data-only builders; Rust supplies the same validation and scheduling used by the standalone engine. A native function can be declared with its existing `{"kind": ...}` function dictionary.

`Engine` uses the current Python executable for workers unless overridden. Long-running core calls, open/close and snapshot acquisition use PyO3 detachment so other Python threads can ingest/query or drive a waiting reader. Methods use shared Rust ownership rather than a Python mutable borrow across computation. `close()` is idempotent and prevents new calls; any already running calls retain ownership until they finish. Join those calls before reopening the same database. Context-manager exit closes the engine without suppressing exceptions. Snapshots remain readable after close and return copies of plan dictionaries.

`PendingError` inherits `TimeoutError`; `ValidationError` and `RetryConflictError` inherit `ValueError`. Capacity, busy, execution and closed errors inherit `EngineError`/`RuntimeError`. Timeouts are nonnegative finite seconds, while event timestamps remain integer nanoseconds. Retry receipts and feed cursors remain scoped to their database.

Reading/mutation batches use native typed objects. Declaration/inspection dictionaries use JSON conversion internally; bulk zero-copy Python ingestion and Arrow query exports remain future work. The binding does not execute arbitrary callbacks under the calling interpreter: versioned Python transforms continue using the existing subprocess/Arrow execution boundary. Local editable installs and wheels both use the release Cargo profile; `uv run` rebuilds the extension when Rust sources change. To check bindings alongside core Rust code, run `cargo clippy --workspace --all-targets -- -D warnings`; `cargo test` continues to default to the Rust core.

## Bounds and remaining work

`Limits` enforces positive worker/epoch/backlog capacities, pending-request count, normalized request bytes, mutations per request, selected input rows per operator, affected groups per operator, and output rows per operator. The driver caps each command at 5 MiB. Python limits enforce elapsed timeout (kill and reap), per-file output/log byte bounds, result schema/keys, and single-thread Polars/BLAS defaults. File sizes are polled every 5 ms and checked after exit; transient disk overshoot is possible. Input Arrow is bounded by admitted request sizes and selected-row limits, not a separate input-byte limit.

There is no hard OS memory limit, CPU quota, or native-function timeout. All current relations fit in RAM, snapshots share structure with their predecessors, and an activation that rebuilds operators or moves their inputs scans their history. The change feed grows without retention. These are explicit prototype limits; tiered history, spilling, retention, and bounded historical repair are subsequent work. The [local benchmark harness](../../benchmarks/README.md) measures the current implementation with seeded load, latency/frontier correlation, stage timings and correctness checks; no throughput target is claimed.

A failed function blocks the prefix with no partial publication or silent skip. Durable accepted requests survive restart. Restore a missing artifact/environment or repair configuration before retry; a full administrative poison-request/repair workflow is not implemented. Recovery restarts unfinished computation rather than resuming staging. Local durability does not provide high availability or host-loss recovery.

Validation includes the eight-step RDF-resolved Python demo; independent full recomputation against 120 randomized update/metadata epochs in serial and parallel engines; shuffled arrivals with different epoch sizes; last-member deletion; a diamond with an unchanged predecessor; shared-source concurrency; inputs accepted during computation; stable pinned snapshots and no-op revisions; changed plans/windows; malformed Python outputs, digest mismatch, timeout and output bounds; transaction rollback and abrupt process exits before/after COMMIT; and Python client retry/reopen behavior.
