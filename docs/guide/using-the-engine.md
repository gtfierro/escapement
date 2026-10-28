# Using the engine

One pass through the API, in the order an application uses it. The blocks run
in order as one program, built on the [running example](../concepts/model.md#the-running-example).
Each step links to the chapter that explains it; the [Python API](../reference/api.md)
lists every call.

Install the bindings from the repository root with `uv sync --locked`.

## 1. Open an engine

```python
import tempfile
from pathlib import Path
from escapement import Engine, FixedBucket, Input, Mutation, Native, Operator, Plan

SECOND = 1_000_000_000          # event times are integer UTC nanoseconds
A, B = "urn:sensor:a", "urn:sensor:b"
ROOM_MEAN = "urn:room:r:mean"

engine = Engine(Path(tempfile.mkdtemp()) / "sensors.duckdb", workers=4)
```

One engine owns one database. Share it across threads instead of opening a
second.

## 2. Declare a plan

```python
room_mean = Operator(
    id="room-mean",
    inputs=[Input(A, "temperature"), Input(B, "temperature")],
    outputs={"mean": ROOM_MEAN},
    window=FixedBucket(width_ns=10 * SECOND),
    function=Native.mean("mean"),
)
plan = Plan(id="plan-1", operators=[room_mean])
```

In a real application the input lists come from a metadata query.
[`examples/rdf_selection.py`](../../examples/rdf_selection.py) builds them with
SPARQL over Turtle. See [operators](../concepts/operators.md).

## 3. Activate it

```python
engine.activate("deploy-1", plan)
```

Activation is a request like any other. It is validated now and takes effect in
the next epoch. To change anything later, activate a plan with a new ID
([definition changes](../concepts/incremental.md#definition-changes)).

## 4. Ingest readings

```python
batch = [Mutation.put(A, 1 * SECOND, 20.0), Mutation.put(B, 2 * SECOND, 30.0)]
receipt = engine.ingest("gateway", "batch-1", batch)
print(engine.status())   # {'epoch': 0, 'accepted': 2, 'applied': 0, 'pending_requests': 2}
```

The receipt means the batch is stored, not that it is visible. Resending under
the same `(source, request_id)` is safe:

```python
assert engine.ingest("gateway", "batch-1", batch) == receipt
```

See [requests and receipts](../concepts/epochs.md#requests-and-receipts).

## 5. Run an epoch

```python
report = engine.step()
print(report["epoch"], report["executions"])
# 1 [{'operator': 'room-mean', 'version': '1', 'groups': 1, 'changed_rows': 1}]
```

In a service, let a background processor step instead:

```python
# processor = engine.start()
# ...
# processor.stop(drain=True)
```

Use one or the other. See [who drives epochs](../concepts/epochs.md#who-drives-epochs).

## 6. Read a snapshot

```python
snap = engine.read_after(receipt)
print(snap.epoch, snap.value(ROOM_MEAN, 0))         # 1 25.0
```

Now correct B. The old snapshot keeps its values:

```python
fix = engine.ingest("gateway", "fix-1", [Mutation.put(B, 2 * SECOND, 10.0)])
engine.step()
latest = engine.read_after(fix)
print(latest.value(ROOM_MEAN, 0), snap.value(ROOM_MEAN, 0))   # 15.0 25.0
```

See [what readers see](../concepts/epochs.md#what-readers-see).

## 7. Read history

```python
print([r.value for r in engine.query(ROOM_MEAN, epoch=1)])    # [25.0]
print([(v.value, v.since_epoch, v.until_epoch) for v in engine.versions(ROOM_MEAN)])
# [(25.0, 1, 2), (15.0, 2, None)]
```

See [reading history](../concepts/storage.md#reading-history).

## 8. Follow the change feed

```python
cursor = (0, 0)
changes = engine.changes(epoch=cursor[0], ordinal=cursor[1], limit=1000)
for change in changes:
    row = change["row"]
    print(change["epoch"], change["weight"], row["key"]["stream"], row["data"]["value"])
if changes:
    cursor = (changes[-1]["epoch"], changes[-1]["ordinal"])   # save with what you wrote
```

See [following the engine](../concepts/storage.md#following-the-engine).

## 9. Explain a value

```python
why = engine.explain(ROOM_MEAN, 0)
print(why["derivation"]["operator"], [r["reading"]["data"]["value"] for r in why["derivation"]["rows"]])
# room-mean [20.0, 10.0]
engine.close()
```

See [provenance](../concepts/storage.md#provenance).

## Next

- Write a Python function: the [function contract](../reference/functions.md).
- Handle errors: [exceptions](../reference/api.md#errors).
- Run continuously: the [live dataflow tutorial](../tutorials/live-dataflow.md).
