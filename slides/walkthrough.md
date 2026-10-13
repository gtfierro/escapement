---
marp: true
theme: default
size: 16:9
paginate: true
footer: Escapement · implementation walkthrough
style: |
  section {
    font-family: "Inter", "Helvetica Neue", Helvetica, Arial, sans-serif;
    font-size: 25px;
    color: #253346;
    background: #ffffff;
    padding: 44px 60px 56px;
    justify-content: flex-start;
  }
  h1 { font-size: 38px; color: #253346; margin-bottom: 0.3em; }
  h2 { font-size: 30px; color: #253346; margin-bottom: 0.3em; }
  h3 { font-size: 22px; color: #5b6b7c; text-transform: uppercase; letter-spacing: 0.06em; margin: 0 0 0.2em; }
  a { color: #2f5d8a; }
  pre { font-size: 15.5px; line-height: 1.32; border-radius: 6px; margin: 0.4em 0; }
  code { font-size: 0.86em; }
  table { font-size: 19px; border-collapse: collapse; }
  section.dense table { font-size: 16px; }
  section.code pre { font-size: 14px; line-height: 1.25; }
  section.dense td, section.dense th { padding: 4px 10px; }
  th { background: #f1f3f5; }
  footer { color: #8d99a6; font-size: 14px; }
  section::after { color: #8d99a6; font-size: 14px; }
  img { display: block; margin: 0.2em auto; }
  .caption { font-size: 17px; color: #5b6b7c; line-height: 1.4; margin-top: 0.3em; }
  .cols { display: grid; grid-template-columns: 1fr 1fr; gap: 28px; align-items: start; }
  .cols-wide { display: grid; grid-template-columns: 1.35fr 1fr; gap: 28px; align-items: start; }
  .small { font-size: 19px; }
  .cols-wide > div:last-child { font-size: 21px; }
  .key { border-left: 4px solid #253346; padding: 6px 14px; background: #f1f3f5; font-size: 20px; margin-top: 0.5em; }
  section.part { justify-content: center; background: #253346; color: #ffffff; }
  section.part h1, section.part h3 { color: #ffffff; }
  section.part footer, section.part::after { color: #8d99a6; }
  section.title { justify-content: center; }
  section.title h1 { font-size: 52px; }
---

<!-- _class: title -->
<!-- _paginate: false -->

# Escapement

### An implementation walkthrough

An embeddable engine that keeps derived sensor streams correct while their inputs change: late readings, corrections, deletions, backfills, and metadata edits.

Rust library · Python bindings · in-memory state · DuckDB persistence

*An escapement is the clock part that releases a gear train one tick at a time. This engine releases accepted work one atomic epoch at a time.*

<div class="caption">

Build this deck with `make slides`. The Python blocks in Part I run in order as one program against `slides/functions.py`, and their printed outputs are copied from a real run.

</div>

---

## The problem: soft sensors are easy to compute and hard to keep correct

A **soft sensor** is a stream computed from other streams: a room's mean temperature, an alarm on that mean, a building total over rooms.

- Sensors report **late**, and historians **backfill** months of data.
- Gateways resend **corrected** values and **delete** bad ones.
- The metadata graph that says which sensor belongs to which room **changes** under the computation.

<div class="key">

**The contract.** After every epoch, the published outputs equal a fresh evaluation of the declared computation over the published inputs. They are published atomically with those inputs, and the engine does work proportional to what changed, not to history.

</div>

---

<!-- _class: part -->

### Part I

# The API by example

Stream in → transform → combine → query → backfill → correct → explain

---

## The running scenario

Four thermometers in two rooms. Four operators, each an ordinary **Python function** over 10-second buckets:

| Operator | Reads | Python function | Writes |
| --- | --- | --- | --- |
| `room-r-mean` | the sensors in room R (A, B) | `room_mean` | `urn:room:r:mean` |
| `room-s-mean` | the sensors in room S (C, D) | `room_mean` | `urn:room:s:mean` |
| `building-total` | both room means | `building_total` | `urn:building:total` |
| `room-r-hot` | room R's mean | `too_hot` | `urn:room:r:hot` |

Two of the operators **combine** the outputs of others, so the plan is a DAG. The engine schedules it, runs independent branches in parallel, and publishes every branch in one commit.

Timestamps are integer **nanoseconds since the Unix epoch**. `1_700_000_600_000_000_000` is 1,700,000,600 seconds.

---

<!-- _class: code -->

## 1 · Open an engine and list each room's sensors

```python
from escapement import Engine, FixedBucket, Input, Mutation, Operator, Plan, PythonFunction

engine = Engine(":memory:", workers=4)   # or a path to a DuckDB file

# Each room's operator gets a list of the streams it reads.
#   Input(stream, role)    role: the name the function sees these readings under,
#                          like a column alias; inputs may share one, and the
#                          engine never acts on it
#   valid_from, valid_to   optional event times when the stream counts as an input,
#                          e.g. a sensor that moved to another room on a given date
room_r_inputs = [
    Input("urn:sensor:a", "temperature"),
    Input("urn:sensor:b", "temperature"),
]
room_s_inputs = [
    Input("urn:sensor:c", "temperature"),
    Input("urn:sensor:d", "temperature"),
]
```

In a real deployment, these lists come from outside the engine. An integrator runs a metadata query, such as "which sensors are in room R?" in SPARQL over a Brick model, and builds one list per operator. The engine never runs the query. It only sees the lists.

---

<!-- _class: code -->

## 2 · Write the transformations as Python functions

<div class="cols">
<div>

```python
# slides/functions.py (excerpt)
import polars as pl

# Every output frame has exactly these columns.
OUTPUT_SCHEMA = {
    "event_time_ns": pl.Int64,
    "sample_key": pl.Int64,
    "value": pl.Float64,
    "quality": pl.UInt32,
}

def room_mean(frame, context):
    # frame: every reading of this room in this bucket
    if frame.is_empty():
        # no readings left: no row, which retracts an old mean
        return {"mean": pl.DataFrame(schema=OUTPUT_SCHEMA)}
    row = {
        "event_time_ns": [context["group"]],  # the bucket's start
        "sample_key": [0],                    # one row per bucket
        "value": [frame["value"].mean()],
        "quality": [0],                       # app-defined flag
    }
    # "mean" is the output port declared on the operator
    return {"mean": pl.DataFrame(row, schema=OUTPUT_SCHEMA)}
```

</div>
<div>

```python
def too_hot(frame, context):
    # frame: room R's mean for this bucket, a single row
    if frame.is_empty() or frame["value"][0] <= 24.0:
        # not hot: no row, which retracts an old alarm
        return {"hot": pl.DataFrame(schema=OUTPUT_SCHEMA)}
    row = {
        "event_time_ns": [context["group"]],
        "sample_key": [0],
        "value": [frame["value"][0]],         # report the hot mean
        "quality": [0],
    }
    return {"hot": pl.DataFrame(row, schema=OUTPUT_SCHEMA)}
```

<div class="small">

- `frame` is a Polars DataFrame holding **every** input row of one bucket, with columns `role`, `stream`, `event_time_ns`, `sample_key`, `value`, and `quality`.
- Each row carries its input's **role**. Both of room R's sensors are `temperature`, so `room_mean` averages them together. Roles would let a function tell kinds of input apart, such as `measured` and `setpoint`.
- `context["group"]` is the bucket's start time.
- The function returns the **whole** answer for that bucket. An empty frame means "no row here".
- `building_total` is the same as `room_mean`, using `.sum()`.

</div>
</div>
</div>

---

<!-- _class: code -->

## 3 · Declare the operators: one per room

```python
ten_seconds = FixedBucket(width_ns=10_000_000_000)

room_r_mean = Operator(
    id="room-r-mean",
    inputs=room_r_inputs,                     # room R's sensors, from slide 5
    outputs={"mean": "urn:room:r:mean"},      # port "mean" writes this stream
    window=ten_seconds,                       # one function call per 10 s bucket
    function=PythonFunction.from_file("slides/functions.py", "room_mean"),
)

room_s_mean = Operator(
    id="room-s-mean",
    inputs=room_s_inputs,
    outputs={"mean": "urn:room:s:mean"},
    window=ten_seconds,
    function=PythonFunction.from_file("slides/functions.py", "room_mean"),
)
```

An operator declares its **inputs**, a **window** (here, fixed 10-second buckets), a **function**, and the output streams it **exclusively owns**. `PythonFunction.from_file` pins the file's SHA-256, so editing the function later means deploying a new operator version.

---

<!-- _class: code -->

## 4 · Combine them, and deploy the plan

```python
building_total = Operator(
    id="building-total",
    # read the outputs of the two room operators above
    inputs=[Input("urn:room:r:mean", "room"), Input("urn:room:s:mean", "room")],
    outputs={"total": "urn:building:total"},
    window=ten_seconds,
    function=PythonFunction.from_file("slides/functions.py", "building_total"),
)

room_r_hot = Operator(
    id="room-r-hot",
    inputs=[Input("urn:room:r:mean", "mean")],
    outputs={"hot": "urn:room:r:hot"},
    window=ten_seconds,
    function=PythonFunction.from_file("slides/functions.py", "too_hot"),
)

plan = Plan(
    id="plan-1",
    operators=[room_r_mean, room_s_mean, building_total, room_r_hot],
)
engine.activate("deploy-1", plan)   # validated now, applied in the next epoch
```

`building-total` and `room-r-hot` **read the outputs of other operators**. That is what creates the DAG edges. The engine derives the DAG and rejects cycles.

---

## The plan, drawn out

![w:1180 h:500](../docs/_generated/diagrams/plan.svg)

<div class="caption">

**What `activate` receives:** a list of operators, each carrying its own input list. The integrator, outside the core, builds the room operators' lists from a metadata query result. The other arrows are references: `building-total` and `room-r-hot` list another operator's output stream as an input, and those references are the DAG's edges. Names are shortened: `room:r` is `urn:room:r`.

</div>

---

<!-- _class: code -->

## Two helpers for printing results

```python
def print_report(report):
    # e["groups"] counts the buckets the operator evaluated (the API calls them groups);
    # changed rows: output rows inserted or retracted
    print("epoch", report["epoch"])
    for e in report["executions"]:
        print("  ", e["operator"], "buckets:", e["groups"], "changed rows:", e["changed_rows"])

def print_stream(stream):
    for reading in engine.snapshot().query(stream):
        print("  ", stream, f"{reading.event_time_ns:_}", reading.value)   # :_ adds the underscores
```

- `engine.step()` returns a **report** of the epoch. Its `executions` list says, for each operator, how many buckets it evaluated and how many output rows changed.
- `engine.snapshot()` returns one consistent epoch. `query(stream)` reads one stream from it in time order.

---

<!-- _class: code -->

## 5 · Stream readings in, step an epoch, read the results

```python
engine.ingest("gateway", "batch-1", [
    Mutation.put("urn:sensor:a", 1_700_000_601_000_000_000, 20.0),
    Mutation.put("urn:sensor:b", 1_700_000_602_000_000_000, 30.0),
    Mutation.put("urn:sensor:c", 1_700_000_603_000_000_000, 18.0),
    Mutation.put("urn:sensor:d", 1_700_000_604_000_000_000, 22.0),
])
report = engine.step()   # apply everything pending as one epoch

print_report(report)
print_stream("urn:room:r:mean")
print_stream("urn:building:total")
print_stream("urn:room:r:hot")
```

```text
epoch 1
   building-total buckets: 1 changed rows: 1
   room-r-hot buckets: 1 changed rows: 1
   room-r-mean buckets: 1 changed rows: 1
   room-s-mean buckets: 1 changed rows: 1
   urn:room:r:mean 1_700_000_600_000_000_000 25.0
   urn:building:total 1_700_000_600_000_000_000 45.0
   urn:room:r:hot 1_700_000_600_000_000_000 25.0
```

---

## 6 · More live data: only the new bucket is computed

```python
engine.ingest("gateway", "batch-2", [
    Mutation.put("urn:sensor:a", 1_700_000_611_000_000_000, 21.0),
    Mutation.put("urn:sensor:b", 1_700_000_612_000_000_000, 23.0),
    Mutation.put("urn:sensor:c", 1_700_000_613_000_000_000, 19.0),
    Mutation.put("urn:sensor:d", 1_700_000_614_000_000_000, 21.0),
])
print_report(engine.step())
print_stream("urn:room:r:mean")
print_stream("urn:room:r:hot")
```

```text
epoch 2
   building-total buckets: 1 changed rows: 1
   room-r-hot buckets: 1 changed rows: 0
   room-r-mean buckets: 1 changed rows: 1
   room-s-mean buckets: 1 changed rows: 1
   urn:room:r:mean 1_700_000_600_000_000_000 25.0
   urn:room:r:mean 1_700_000_610_000_000_000 22.0
   urn:room:r:hot 1_700_000_600_000_000_000 25.0
```

Each operator evaluated **one bucket**, the one that starts at `…610_000_000_000`. The bucket at `…600…` was not re-read. `room-r-hot` ran, but 22 is not above 24, so it returned an empty frame. No alarm existed for that bucket, so nothing changed.

---

<!-- _class: code -->

## 7 · Now a historian backfills old data

```python
history = []
# three old buckets, about ten minutes before the live data
for timestamp in [1_700_000_000_000_000_000, 1_700_000_010_000_000_000, 1_700_000_020_000_000_000]:
    history.append(Mutation.put("urn:sensor:a", timestamp, 19.0))
    history.append(Mutation.put("urn:sensor:b", timestamp, 21.0))
    history.append(Mutation.put("urn:sensor:c", timestamp, 17.0))
    history.append(Mutation.put("urn:sensor:d", timestamp, 19.0))

engine.ingest("historian", "backfill-1", history)
print_report(engine.step())
print_stream("urn:room:r:mean")
```

```text
epoch 3
   building-total buckets: 3 changed rows: 3
   room-r-hot buckets: 3 changed rows: 0
   room-r-mean buckets: 3 changed rows: 3
   room-s-mean buckets: 3 changed rows: 3
   urn:room:r:mean 1_700_000_000_000_000_000 20.0
   urn:room:r:mean 1_700_000_010_000_000_000 20.0
   urn:room:r:mean 1_700_000_020_000_000_000 20.0
   urn:room:r:mean 1_700_000_600_000_000_000 25.0
   urn:room:r:mean 1_700_000_610_000_000_000 22.0
```

Arriving late doesn't matter: old readings are ordinary input keyed by **event time**. They make three new buckets per operator, and the live buckets are untouched.

---

## 8 · A late correction ripples through the DAG

```python
engine.ingest("gateway", "fix-1", [
    Mutation.put("urn:sensor:b", 1_700_000_602_000_000_000, 10.0),   # was 30.0
])
report = engine.step()
print_report(report)

for change in engine.changes():
    if change["epoch"] == report["epoch"]:
        row = change["row"]
        # weight -1 retracts a row, +1 inserts one
        print("  ", f"{change['weight']:+d}", row["key"]["stream"], f"{row['key']['time']:_}", row["data"]["value"])
```

```text
epoch 4
   building-total buckets: 1 changed rows: 2
   room-r-hot buckets: 1 changed rows: 1
   room-r-mean buckets: 1 changed rows: 2
   room-s-mean buckets: 0 changed rows: 0
   -1 urn:building:total 1_700_000_600_000_000_000 45.0
   +1 urn:building:total 1_700_000_600_000_000_000 35.0
   -1 urn:room:r:hot 1_700_000_600_000_000_000 25.0
   -1 urn:room:r:mean 1_700_000_600_000_000_000 25.0
   +1 urn:room:r:mean 1_700_000_600_000_000_000 15.0
   -1 urn:sensor:b 1_700_000_602_000_000_000 30.0
   +1 urn:sensor:b 1_700_000_602_000_000_000 10.0
```

---

## What the correction did

- `room-s-mean` had **no changed input**, so it evaluated zero buckets.
- `room-r-mean` recomputed **one** bucket: (20 + 10) / 2 = 15.
- `room-r-hot` received 15, returned an empty frame, and the engine **retracted** the old alarm row. The function contains no retraction code.
- `building-total` waited for both room means, then recomputed 15 + 20 = 35.
- The source correction and every derived change were published in **one** epoch, as signed rows. Rows with weight `-1` retract old values, and rows with weight `+1` insert new ones.

<div class="key">

Nothing in `functions.py` knows about corrections, late data, or retractions. Each function sees one complete bucket and returns its complete answer. The engine works out which buckets to recompute and what changed.

</div>

---

<!-- _class: code -->

## 9 · History and explanation come for free

```python
# every value the 600 s bucket has had, and the epochs it was current for
for version in engine.versions("urn:building:total",
                               start=1_700_000_600_000_000_000, end=1_700_000_610_000_000_000):
    print("  ", version.value, "from epoch", version.since_epoch, "until epoch", version.until_epoch)

# the stream exactly as epoch 2 published it
for reading in engine.query("urn:building:total", epoch=2,
                            start=1_700_000_600_000_000_000, end=1_700_000_610_000_000_000):
    print("   as of epoch 2:", reading.value)

# the exact input rows the function received for this value
explanation = engine.explain("urn:building:total", 1_700_000_600_000_000_000)
for row in explanation["derivation"]["rows"]:
    print("   input:", row["reading"]["key"]["stream"], row["reading"]["data"]["value"])
```

```text
   45.0 from epoch 1 until epoch 4
   35.0 from epoch 4 until epoch None
   as of epoch 2: 45.0
   input: urn:room:r:mean 15.0
   input: urn:room:s:mean 20.0
```

`versions` lists every value a key has had, with the epochs during which it was current. `until epoch None` means it is still current. `query(..., epoch=2)` reads a stream as published by that epoch. `explain` returns exactly the rows the function received.

---

## What you never wrote

<div class="cols">
<div>

**In the application**

- no incremental logic: each function sees a complete bucket
- no "which buckets are dirty?" bookkeeping
- no retraction code for the alarm
- no ordering between the room means and the total
- no history table, audit log, or lineage store

</div>
<div>

**In the engine**

- changed keys → affected buckets, per operator
- complete-bucket evaluation, then a diff
- dependency-counted parallel DAG
- one atomic commit of signed rows
- versions and explanations derived from the log

</div>
</div>

<div class="key">

The core abstraction is a **materialized function**. Write **X** for all input readings, **F** for the declared functions, and **Y = F(X)** for all outputs. When an epoch changes the inputs by **ΔX**, the engine publishes ΔX together with the output changes **ΔY** that make Y equal F(X) again.

</div>

---

![w:1060 h:450](../docs/_generated/diagrams/materialized-function.svg)

<div class="caption">

**The contract for one epoch**, in the notation of the previous slide. X[1] and Y[1] are the inputs and outputs after epoch 1. A correction ΔX[2] turns X[1] into X[2]. Evaluating F on each side gives the old and new results, and their difference ΔY is a set of signed rows. This is *what* is computed. The engine never re-evaluates F over all of X. The rest of the deck shows *how* it gets ΔY from ΔX.

</div>

---

<!-- _class: part -->

### Part II

# Architecture and implementation

Follow Figure 1 from the writers at the top to the readers at the bottom

Code in this part is Python-style pseudocode. Each slide names the Rust function it summarizes.

The figures use a small version of the running example, with times written in seconds: `A@1s = 20` means sensor A read 20 at 1 s, and `mean@0s` is room R's mean for the bucket starting at 0 s.

In this part, a **group** is the input of one function call: one operator's readings in one bucket.

---

<div class="cols-wide">
<div>

![w:620 h:590](../docs/_generated/diagrams/overview.svg)

</div>
<div>

## The system at a glance

**Writers** submit requests to a **durable inbox**. A receipt means the request is on disk.

An **epoch** takes a prefix of the inbox, applies it to a private copy of the state, evaluates the operator DAG, and diffs old against new.

One **atomic commit** publishes to two places:

- the in-memory **snapshot** that applications read, and
- the DuckDB **change log** that feeds, history, and `explain` read.

<div class="caption">

Square boxes hold data. Rounded boxes perform operations. Cylinders are durable. The dark bar is the commit point.

</div>
</div>
</div>

---

![w:1100 h:440](../docs/_generated/diagrams/modules.svg)

<div class="caption">

**The crate, about 3,000 lines of Rust.** The shaded middle column is the call path of one epoch. `Engine::step` hands the keys changed by the epoch's requests to the scheduler, which runs operators through an `Executor` and stages their writes into a candidate `Snapshot`. `Store` owns everything durable. Python, the CLI, and the background `Processor` are thin front ends over `Engine`.

</div>

---

## The data model: keyed rows and signed changes

```python
Key      = (stream, time_ns, sample)              # the identity of one reading
                                                  # sample: tells apart rows at one time (usually 0)
Reading  = (key, value, quality, revision)        # quality: an app-defined flag
                                                  # revision: what last changed it

Mutation = put(key, value) | delete(key)          # what writers send

Change   = (epoch, ordinal, weight, reading)      # what the engine publishes
           # ordinal: position within the epoch, so the feed has a total order
           # weight -1 retracts a whole old row, weight +1 inserts a whole new row
```

- A **key** is the unit of identity. A put to a key that already exists is a correction.
- A **change** always carries the whole row, so a consumer can apply a feed without reading anything else.
- Sources, derived streams, and history all have this one shape.

<div class="caption">Summarizes the types in <code>model.rs</code>.</div>

---

## Declarations: operators and plans

```python
Operator   = (id, version,                        # e.g. room_r_mean on slide 7
              inputs,                             # a list of Input; not part of the version
              window,                             # pointwise, or fixed(width_ns)
              function,                           # python(path, sha256, entrypoint), or built-in
              outputs)                            # {port: stream}, exclusively owned

Input      = (stream, role,                       # role: an alias the function sees; may be shared
              valid_from, valid_to,               # optional event-time validity
              context)                            # optional labels for the function

Plan       = (id, operators)                      # slide 8; deployed as one unit, ID immutable
```

`(id, version)` names an immutable **definition**: window, function, and outputs. Inputs are not part of it, so a new plan can give an operator a new input list (say, a sensor moved rooms) without a new version, and only the affected buckets are recomputed. Everything is plain data with one JSON form. Python, the CLI, and the durable inbox all share it. A Python function is pinned by the **SHA-256** of its file, so editing the function means deploying a new operator version.

<div class="caption">Summarizes <code>Operator</code>, <code>Input</code>, <code>Window</code>, <code>Function</code>, and <code>Plan</code> in <code>model.rs</code>.</div>

---

<!-- _class: code -->

## Activation compiles a plan into a DAG

```python
def compile(plan):
    # 1. Every output stream gets exactly one owner.
    owner = {}                                    # stream -> the operator that writes it
    for op in plan.operators:
        for stream in op.outputs:
            if stream in owner:
                reject("two operators write " + stream)
            owner[stream] = op

    # 2. Reading a stream that some operator owns makes an edge: owner -> reader.
    edges = []
    for op in plan.operators:
        for input in op.inputs:
            if input.stream in owner:             # a derived stream, not a raw sensor
                edges.append((owner[input.stream], op))   # e.g. room-r-mean -> building-total

    # 3. A cycle would mean an operator waits on its own output.
    if has_cycle(edges):
        reject("dataflow must be acyclic")
    return DAG(plan.operators, edges), owner      # kept with the plan; used every epoch
```

<div class="key">

**Exclusive output ownership** is what makes the DAG derivable and parallelism safe. Two operators never write the same stream, and a gateway can never write a derived one.

</div>

<div class="caption">Summarizes <code>plan::compile</code>.</div>

---

## The inbox: durable, idempotent admission

```python
def submit(source, request_id, request):
    validate(request)                                    # bad input fails here, not mid-epoch
    digest = hash(to_json(request))                      # fingerprint of the exact content

    if (source, request_id) in retry_index:              # a resend
        if retry_index[source, request_id].digest == digest:
            return the original receipt
        reject(RetryConflict)                            # same identity, different content

    if number_of_pending_requests >= max_pending:        # the inbox is full
        reject(Capacity)                                 # back-pressure: the writer retries later

    in one DuckDB transaction:                           # all three writes, or none
        insert (source, request_id, seq, digest) into retries   # remember for resends
        insert (seq, json) into pending                  # the request itself
        next_seq = seq + 1                               # seq orders the inbox
    return Receipt(seq)                                  # durable from here on, even across a crash
```

- A receipt means **accepted**, not **applied**. `read_after(receipt)` waits for the epoch that applies it.
- The retry index is bounded. It keeps at least the latest `retry_window` identities (default 100,000).

<div class="caption">Summarizes <code>Engine::submit</code> and <code>Store::submit</code>.</div>

---

![w:1140 h:470](../docs/_generated/diagrams/epoch-pipeline.svg)

<div class="caption">

**The five stages of one epoch**, shown for B's correction with the rows each stage produces. Shaded cells were written by that stage. Stages 1–4 work on a private candidate, so readers still see epoch 1 and nothing touches the database. Stage 5 is one DuckDB transaction followed by a pointer swap. The changed keys grow as the epoch runs: first the source key B@2s, then each operator's output, mean@0s.

</div>

---

## One epoch, in one function

```python
def step():
    old = the published snapshot              # what readers see right now
    requests = the oldest pending requests, at most 128   # a contiguous prefix of the inbox

    candidate = copy(old)                     # O(1): see the next slide
    changed = {}                              # stream -> set of keys changed this epoch

    for request in requests:                  # ① take the prefix  ② apply it, in order
        for mutation in request:              # put or delete, oldest first: last write wins
            write mutation into candidate
            changed[mutation.stream].add(mutation.key)   # remember every touched key
        if request activates a plan:
            candidate.plan = compile(request.plan)   # the last plan in the prefix wins

    evaluate_dag(old, candidate, changed)     # ③ adds each operator's output keys to changed
    changes = diff(old, candidate, changed)   # ④ signed rows
    commit(candidate, changes)                # ⑤ one transaction, then swap
```

<div class="key">

The store lock is held only to copy the snapshot, to read the prefix, and to commit. **Ingestion and queries keep running while an epoch computes**, and they read the old snapshot.

</div>

<div class="caption">Summarizes <code>Engine::step</code>.</div>

---

## Snapshots: persistent maps make the candidate free

<div class="cols-wide">
<div>

![w:640 h:520](../docs/_generated/diagrams/snapshots.svg)

</div>
<div>

```python
# model::Snapshot; OrderedMap is imbl::OrdMap,
# a persistent B-tree
Snapshot = (
    epoch, applied, plan,
    streams: {stream: OrderedMap[(time, sample) -> Reading]},
)

copy(snapshot)            # O(1): the copy points at
                          # the same tree nodes
candidate.put(key, row)   # copies only the path
                          # from the root to key;
                          # old readers keep theirs
```

<div class="small">

- **The figure.** Each epoch's root points to its streams, and each stream to its rows. Epoch 2 wrote only B and the mean, so only those are **new**. Stream A is shared.
- **Candidate.** Copying costs the same however much history there is.
- **Pinned readers.** A snapshot you hold stays valid, at the cost of only the nodes later epochs replaced.
- **Range reads.** A query walks one stream's ordered map.

</div>


</div>
</div>

---

## Which groups does an epoch evaluate?

![w:1000 h:470](../docs/_generated/diagrams/affected-groups.svg)

<div class="caption">

Each column is one group: room R's readings in one 10-second bucket, in event-time order from left to right. Rows follow one epoch from top to bottom. A change to a row can only affect the groups that contain it. Here a correction re-evaluates bucket 0 s, a late arrival creates bucket 20 s, and a deletion empties bucket 30 s, whose old row is therefore retracted. Bucket 10 s is never read.

</div>

---

## Changed keys → affected buckets

```python
def affected_groups(op, changed):
    groups = set()                                           # bucket start times to recompute
    for stream in op.inputs:                                 # only this operator's inputs
        for (time, sample) in changed.get(stream, []):       # only keys changed this epoch
            if an input (old or new) makes this stream valid for op at this time:
                groups.add(op.window.bucket_start(time))     # e.g. 602 s -> bucket 600 s

    if op's inputs did not change:                           # e.g. no sensor moved rooms
        return groups                                        # the common case stops here

    # Metadata path: an input was added, removed, or had its validity changed.
    # Validity is in event time, so scan that stream's history once and add
    # every group whose rows or inputs differ.
    ...
```

<div class="key">

Work is **O(changed keys + size of the groups they touch)**. History length doesn't enter the common path. A backfill of three buckets costs three groups per operator.

</div>

<div class="caption">Summarizes <code>scheduler::affected_groups</code>.</div>

---

<!-- _class: code -->

## One operator: select, group, call, replace

<div class="cols-wide">
<div>

![w:640 h:560](../docs/_generated/diagrams/operator-evaluation.svg)

</div>
<div>

1. **Select.** Keep only room R's sensors. C is in room S, so it is dropped.
2. **Group.** Put each row in the bucket holding its event time. The width comes from the operator's **window** (below).
3. **Call.** Run the function **once per group, on the group's complete input**.
4. **Write.** Each result is stored at its bucket's start time.

```python
# Slide 7: each operator got window=ten_seconds
WIDTH = 10_000_000_000                 # a duration: 10 seconds in ns
ten_seconds = FixedBucket(width_ns=WIDTH)

# What the engine does with it (Window::group):
def bucket_start(t):
    # round a timestamp down to a multiple of WIDTH
    return (t // WIDTH) * WIDTH

t = 1_700_000_602_000_000_000          # a timestamp: B's reading
group = bucket_start(t)                # 1_700_000_600_000_000_000
# group is a timestamp too: the bucket's start,
# covering ...600 s up to (not incl.) ...610 s
```

</div>
</div>

---

## Evaluating one operator: complete groups in, replacement rows out

```python
def evaluate_operator(op, candidate, changed):
    groups = affected_groups(op, changed)       # e.g. just the bucket at 600 s
    inputs = [every row of group g in candidate for g in groups]   # complete groups, not deltas
    outputs = run_function(op, inputs)          # Python: one process for all the groups

    for group, new_rows in zip(groups, outputs):
        check new_rows: declared ports, finite values, at the group's timestamp  # trust nothing
        old_rows = candidate rows of op's output streams in this group   # the stored answer
        delete old rows that new_rows no longer contains    # an empty result retracts
        put new rows that differ from the old ones          # identical rows are left alone
        add every key touched to changed       # so downstream operators see it
```

<div class="key">

**Why complete groups?** The function never sees "what changed", so user code has no incremental logic. Corrections, late data, and deletions all reduce to "recompute this group and diff". An empty result **retracts**. An identical result changes **nothing**, and propagation stops there.

</div>

<div class="caption">Summarizes <code>scheduler::evaluate_node</code>.</div>

---

## Python functions: one process per operator per epoch

<div class="cols">
<div>

```python
# In the engine (Rust)
def run_python(op, groups):
    # refuse a file edited since deploy
    check sha256(op.path) == op.sha256
    for i, group in enumerate(groups):
        write input-i.arrow    # the rows
        write context-i.json   # group start,
                               # inputs
    start one process: worker.py
    wait; kill it on timeout or
          oversized output
    return [read output-i.arrow
            for i in range(len(groups))]
```

</div>
<div>

```python
# In the worker process (python/worker.py)
function = load(path, entrypoint)  # import once
for i in range(group_count):       # each group
    frame = read input-i.arrow as Polars
    context = read context-i.json
    result = function(frame, context)  # your code
    # every declared port, the four output columns
    check ports and schema of result
    write result to output-i.arrow
```

</div>
</div>

- The module is imported **once per epoch**, not once per group.
- Rows travel as **Arrow**, so a Polars frame arrives without row-by-row conversion.
- A worker that fails, times out, or writes too much fails the epoch, and nothing is published. Functions must be deterministic and read only their group.

<div class="caption">Summarizes <code>PythonExecutor::evaluate_groups</code> and <code>python/worker.py</code>.</div>

---

## The scheduler: a dependency-counting ready queue

<div class="cols-wide">
<div>

![w:640 h:430](../docs/_generated/diagrams/parallel-dag.svg)

</div>
<div>

```python
def evaluate_dag(dag, candidate, changed):
    # parents each operator is still waiting for
    waiting = {op: number of parents of op}
    ready = [op for op in dag if waiting[op] == 0]
    while some operator is unfinished:
        # fill the worker threads
        while ready and running < workers:
            op = ready.pop()
            start evaluate_operator(op, copy(candidate),
                                    changed) on a thread
        op, result = wait for any running operator
        # owned outputs: no two results collide
        merge result into candidate and changed
        for child in dag.children(op):  # release it
            waiting[child] -= 1
            if waiting[child] == 0:
                ready.append(child)
```

</div>
</div>

<div class="caption">

There are no level barriers: an operator starts as soon as its own parents finish. Operators own disjoint outputs, so merging results never conflicts. A node with zero groups (Room S) still has to *complete* before the total starts. The figure also shows an alarm on room S, which the code example leaves out. Summarizes <code>scheduler::evaluate</code>.

</div>

---

## Diff: old vs new, only at changed keys

```python
def diff(old, new, changed):
    changes = []
    for key in changed:                        # sources and outputs alike
        before = old.get(key)                  # as readers see it now (None if absent)
        after = new.get(key)                   # as this epoch will publish it
        if before == after:
            continue                           # changed and changed back: nothing to publish
        if before is not None:
            changes.append((-1, before))       # retract the whole old row
        if after is not None:
            changes.append((+1, after))        # insert the whole new row
    return changes                             # a correction gives a (-1, +1) pair
```

`changed` is allowed to over-approximate, because the comparison filters it. An extra key costs only a lookup, never a wrong row.

<div class="caption">Summarizes <code>scheduler::changes</code>.</div>

---

## Commit: one transaction, then a pointer swap

```python
def commit(candidate, changes, executions):
    in one DuckDB transaction:                  # durable all at once, or not at all
        append changes to the changes table     # one bulk append, not a statement per row
        delete the applied requests from pending    # they are now part of history
        record the epoch, any activated plan, and which operators ran   # provenance
        set state.epoch and state.applied       # how far the inbox has been applied
    published_snapshot = candidate              # readers switch epochs here, atomically
```

<div class="cols">
<div class="small">

**Atomic visibility.** Source rows, derived rows, the plan, and the applied frontier change together. A reader sees epoch *k* or *k + 1*, never a mix.

</div>
<div class="small">

**Failure.** Any error before the commit discards the candidate. The requests are still in `pending`, so the next `step()` simply tries again.

</div>
</div>

<div class="caption">Summarizes <code>Store::publish</code>.</div>

---

## Storage: one log, two views

<div class="cols-wide">
<div>

![w:640 h:470](../docs/_generated/diagrams/storage.svg)

</div>
<div>

```sql
CREATE TABLE changes (
  epoch, ordinal, weight,
  stream, event_time, sample,
  value, quality, revision);

-- each value is current from the epoch
-- that inserted it until the key's next change
CREATE VIEW versions AS
SELECT ... FROM (
  SELECT *, epoch AS since_epoch,
    lead(epoch) OVER (
      PARTITION BY stream, event_time, sample
      ORDER BY epoch, ordinal) AS until_epoch
  FROM changes)
WHERE weight = 1;

CREATE VIEW readings AS
SELECT * FROM versions
WHERE until_epoch IS NULL;
```

</div>
</div>

<div class="caption">

In the tables, `ord` is the ordinal and `w` the weight. `changes` is the **only** table holding readings. "As of epoch E" means `since ≤ E < until`. With no separate current table, nothing can drift out of sync with the log.

</div>

---

## Recovery and explanation fall out of the log

<div class="cols">
<div>

**Opening a database = loading a view**

```python
def open(path):
    # from the plans recorded per epoch
    plan = the latest activated plan
    # current rows only, from the log
    snapshot = SELECT * FROM readings
    # requests still in pending are
    # simply the next epoch's input
```

<div class="small">

There is no replay log, no checkpoint, and no recovery mode.

</div>
</div>
<div>

**Lineage is recomputed, not stored**

```python
def explain(stream, time, epoch):
    plan = the plan active at epoch
    op = plan.owner.get(stream)  # who wrote it
    if op is None:               # a sensor wrote it
        return "a source reading"
    group = op.window.bucket_start(time)
    # rebuild that group's input from history
    rows = every row of group,
           read from versions as of epoch
    return rows                # what the function saw
```

<div class="small">

Storing lineage per row would multiply storage by every operator's fan-in.

</div>
</div>
</div>

<div class="caption">Summarizes <code>Store::open</code> and <code>Engine::explain</code>.</div>

---

<!-- _class: dense -->

## Key design choices

| Choice | Where | What it buys |
| --- | --- | --- |
| Functions see **complete groups**, and the engine diffs their output | `scheduler::evaluate_node` | No incremental user code. Retraction and early stopping come free. |
| **Changed keys** mapped to buckets through the window | `scheduler::affected_groups` | Work proportional to change. Backfills cost what they touch. |
| **Persistent maps** (`imbl::OrdMap`) | `model::Snapshot` | O(1) candidate and pinned readers. No copy-on-epoch. |
| **Exclusive output ownership** | `plan::compile` | The DAG is derivable, merges are conflict-free, parallelism is safe. |
| Store lock held only at the edges of an epoch | `Engine::step` | Ingest and reads proceed during compute. |
| **One append-only log** and SQL views | `store.rs` | History, as-of reads, and recovery without a second source of truth. |
| Bulk `appender` writes in one transaction | `Store::publish` | Commit cost is one transaction, not one per row. |
| One Python process per operator per epoch, over Arrow | `PythonExecutor` | Import cost paid once per epoch, not once per group. |
| Lineage recomputed on demand | `Engine::explain` | Exact provenance without fan-in storage. |

---

## Boundaries and what's next

<div class="cols">
<div>

**Deliberately outside the core**

- Metadata queries. The integrator builds each operator's input list.
- Function purity. Declarations are validated, but Python can't be proven pure.
- Transport. Sinks and mirrors follow the `changes` and `epochs` cursors.
- Scale. One process owns one database, and current state fits in memory.

</div>
<div>

**Future work**

- rolling windows
- SQL operators
- pooled Python workers
- tiered or archived history
- a network service
- independently committing parts of the DAG

</div>
</div>

<div class="key">

**Invariant.** For fixed source readings, input lists, and operator versions, applying corrections in any batching or order converges to a full recomputation, and retry and restart preserve it.

</div>

<div class="caption">

Read more: `docs/index.md` (the book), `CORE.md` (the semantic core), and `docs/reference/api.md` (exact contracts).

</div>
