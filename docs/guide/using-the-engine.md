# Using the engine

This chapter walks through the whole API once, in the order an application
uses it: open, declare, activate, ingest, drive, read, follow, and explain. It
uses the Python bindings. The Rust API has the same shape, and the
[table at the end](#api-at-a-glance) maps every call. The code blocks run in
order as one program, using the running example from the
[concepts chapters](../concepts/model.md).

Install the bindings from the repository root with `uv sync --locked`. The
first build compiles DuckDB.

## 1. Open an engine

```python
import tempfile
from pathlib import Path
from escapement import Engine, FixedBucket, Input, Mutation, Operator, Plan

SECOND = 1_000_000_000          # event times are integer UTC nanoseconds
A, B = "urn:sensor:a", "urn:sensor:b"
ROOM, ROOM_MEAN = "urn:room:r", "urn:room:r:mean"

database = Path(tempfile.mkdtemp()) / "sensors.duckdb"
engine = Engine(database, workers=4)
```

One `Engine` owns one database file. A second owner, in this process or
another, is refused. Share the one engine across threads instead: its calls
release the GIL, so ingestion and queries can run while another thread
computes. `":memory:"` opens a throwaway database, and a `postgres://` URL
keeps the database in PostgreSQL ([storage](../concepts/storage.md#postgresql)). Close the engine with
`engine.close()`, or use it as a context manager.

## 2. Declare a plan

A plan is a list of operators. Each operator lists its own inputs: the
streams it reads, the role each plays, and when each is valid.

```python
room_mean = Operator(
    id="room-mean",
    inputs=[
        Input(A, "temperature", valid_from=0),   # valid_to=None: still valid
        Input(B, "temperature", valid_from=0),
    ],
    outputs={"mean": ROOM_MEAN},
    window=FixedBucket(width_ns=10 * SECOND),
    function={"kind": "mean", "port": "mean", "per_stream": False},
)
plan = Plan(id="plan-1", operators=[room_mean])
```

In practice, input lists come from a metadata query, such as "which sensors
are in room R". The examples include
[`resolve_turtle`](../../examples/rdf_selection.py), which runs SPARQL over a
Turtle file with rdflib and returns each room's list.
Validity bounds are event times: `valid_from=0, valid_to=None` means "from
1970 onward". Omitting `valid_from` means "always".

For a Python function, use `PythonFunction.from_file(path, "entrypoint")`. It
pins the module's SHA-256, so editing the file later requires a new operator
version. See [the function contract](../concepts/operators.md#the-function-contract).

## 3. Activate it

```python
deploy = engine.activate("deploy-1", plan)
```

Activation is an ordinary request. It is validated now (acyclic DAG, unique
output owners, well-formed inputs) and takes effect in the next epoch,
atomically with any data in that epoch. Plan IDs are immutable. To change
anything, including inputs after a metadata edit, activate a plan with a new
ID. An operator's version names its definition (window, function, outputs),
not its inputs. An operator with new inputs under the same version
re-evaluates only the groups whose inputs moved. A changed definition needs a
new version, and that operator is rebuilt.

## 4. Ingest readings

```python
batch = [Mutation.put(A, 1 * SECOND, 20.0), Mutation.put(B, 2 * SECOND, 30.0)]
receipt = engine.ingest("gateway", "batch-1", batch)
print(engine.status())   # {'epoch': 0, 'accepted': 2, 'applied': 0, 'pending_requests': 2}
```

`ingest(source, request_id, mutations)` returns a `Receipt` once the batch is
durable. `(source, request_id)` is the retry identity. Resending the same batch
under it returns the same receipt and applies nothing twice:

```python
assert engine.ingest("gateway", "batch-1", batch) == receipt
```

`Mutation.put` inserts or corrects a key. `Mutation.delete` removes one.
Both take an optional `sample_key`, and `put` takes an optional `quality`. A
request may not repeat a key. A value is a finite number or a string.

## 5. Drive epochs

Either step explicitly:

```python
report = engine.step()          # None when there is nothing pending
print(report["epoch"], report["executions"])
# 1 [{'operator': 'room-mean', 'version': '1', 'groups': 1, 'changed_rows': 1}]
```

or let a background processor do it:

```python
# processor = engine.start(interval=0.05)   # steps whenever work is pending
# ...
# processor.stop(drain=True)                # finish accepted work, then stop
```

Use one or the other, not both. The processor pauses on a failed epoch. Its
`status()` reports the error, and `retry()` resumes after you fix the cause.
`processor.read_after(receipt, timeout=30)` waits for publication.

## 6. Read a consistent snapshot

```python
snap = engine.read_after(receipt)                   # an epoch that includes the receipt
print(snap.epoch, snap.value(ROOM_MEAN, 0))         # 1 25.0
rows = snap.query(ROOM_MEAN, start=0, end=60 * SECOND)
```

A `Snapshot` is immutable. Every read through it, for any stream, comes from
the same epoch. Hold onto it, and it stays valid while later epochs publish.

Now correct B and observe both epochs:

```python
fix = engine.ingest("gateway", "fix-1", [Mutation.put(B, 2 * SECOND, 10.0)])
engine.step()
latest = engine.read_after(fix)
print(latest.value(ROOM_MEAN, 0), snap.value(ROOM_MEAN, 0))   # 15.0 25.0
```

## 7. Read history

```python
print([r.value for r in engine.query(ROOM_MEAN, epoch=1)])                      # [25.0]
print([(v.value, v.since_epoch, v.until_epoch) for v in engine.versions(ROOM_MEAN)])
# [(25.0, 1, 2), (15.0, 2, None)]
```

`query(..., epoch=E)` returns a stream as published by epoch E. Without `epoch`,
it reads the latest epoch from memory. `versions` returns every value a key has
had and the epochs during which each was current. See
[Storage and history](../concepts/storage.md#reading-history).

## 8. Follow the feeds

```python
cursor = (0, 0)
changes = engine.changes(epoch=cursor[0], ordinal=cursor[1], limit=1000)
for change in changes:
    row = change["row"]
    print(change["epoch"], change["weight"], row["key"]["stream"], row["data"]["value"])
if changes:
    cursor = (changes[-1]["epoch"], changes[-1]["ordinal"])   # persist with your writes
```

`changes` returns signed rows after an exclusive cursor. `epochs` returns one
provenance record per epoch. A consumer applies the weights (`−1` retracts,
`+1` inserts) and stores its cursor atomically with what it wrote, so a replay
after a crash is harmless.

## 9. Explain a value

```python
why = engine.explain(ROOM_MEAN, 0)
print(why["derivation"]["operator"], [r["reading"]["data"]["value"] for r in why["derivation"]["rows"]])
# room-mean [20.0, 10.0]
engine.close()
```

`explain(stream, time, epoch=E)` returns the reading and, for a derived row,
the plan, operator, group, and exact input rows and inputs its function
received at epoch E. Call it on those inputs to walk upstream.

## Errors

| Exception | Raised when |
| --- | --- |
| `ValidationError` (`ValueError`) | a request, plan, or function output breaks a contract, including a request over `max_mutations` or `max_request_bytes` |
| `RetryConflictError` (`ValueError`) | a retry identity is reused with different content |
| `CapacityError` | the inbox is full (`max_pending_requests`; retry later), or an epoch exceeds its input-row, group or output-row limit (raise the limit) |
| `PendingError` (`TimeoutError`) | `read_after` timed out before the receipt was applied |
| `ExecutionError` | a function failed; the epoch published nothing |
| `BusyError` | another epoch is already running |
| `ClosedError` | the engine was closed |

`CapacityError`, `ExecutionError`, `BusyError`, and `ClosedError` derive from
`EngineError`, which derives from `RuntimeError`.

(api-at-a-glance)=
## API at a glance

| Purpose | Python | Rust | JSON command driver |
| --- | --- | --- | --- |
| Open | `Engine(path, workers=…)` | `Engine::open(path, Limits, executor)` | `escapement DB [PYTHON]` |
| Deploy | `activate(id, plan)` | `submit(src, id, Request::Activate{plan})` | `submit` |
| Ingest | `ingest(src, id, mutations)` | `submit(src, id, Request::Mutations{…})` | `submit` |
| Drive | `step()`, `start()` → `Processor` | `step()`, `Processor::start(engine, interval)` | `step` |
| Wait | `read_after(receipt, timeout=)` | `read_after(receipt, timeout)` | `read_after` |
| Read now | `snapshot()`, `status()` | `snapshot()`, `status()` | `snapshot` |
| Read history | `query(stream, epoch=)`, `versions(stream)` | `query(stream, Range, epoch)`, `versions(stream, Range)` | `query`, `versions` |
| Follow | `changes(epoch=, ordinal=)`, `epochs(epoch=)` | `changes(e, o, limit)`, `epochs(e, limit)` | `changes`, `epochs` |
| Explain | `explain(stream, time, epoch=)` | `explain(&key, epoch)` | `explain` |

The [API contracts](../reference/api.md) give exact semantics and bounds. The
[data model reference](../reference/data-model.md) lists every type and default
limit.
