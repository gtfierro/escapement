# Design and intended use

Escapement computes derived time series from input readings and a plan. It
does nothing else. Graphs, queries, units and order-dependent state belong to
the integrator. This chapter states the engine's contract and shows how to
build different processing semantics on it.

## Terms

- **Reading:** a number or text at a key: stream, measurement time and
  sample.
- **Plan:** the complete list of operators the engine runs. The integrator
  writes it. Activating a new plan replaces the old one.
- **Operator:** one computation in the plan. It has a function, a window, its
  inputs and its output streams.
- **Input:** a stream that an operator reads, with a role and a span.
- **Span:** the measurement-time interval in which a stream counts as an
  input, from `valid_from` to `valid_to`. By default it has no start and no
  end.
- **Window:** how an operator divides measurement time: pointwise, fixed
  buckets or rolling.
- **Group:** one window instance, such as the 10:00 bucket. The operator
  computes one result per group.
- **Epoch:** one batch of requests applied and published together.

The [concepts chapters](../concepts/model.md) explain each term.

## The rule

An output depends only on the input readings and the plan.

- An operator receives every reading in its group's window.
- An operator does not receive the change that triggered it.
- An operator returns its complete result for the group.
- An operator must not keep state between calls. The engine recycles,
  replicates and replays Python workers.
- The engine compares each result with the stored rows and publishes only the
  differences.

This gives three guarantees:

- **Order does not matter.** The same readings and plan produce the same
  outputs, in any arrival order.
- **Corrections are applied.** A late or corrected reading recomputes every
  window that reads it.
- **A new plan recomputes the past.** Activating a plan recomputes all history
  that it changes:
  - A changed operator definition recomputes all of that operator's outputs.
  - A changed input recomputes every window that reads that input.
  - To change only part of the timeline, set `valid_from` and `valid_to` on the
    inputs.

## Two clocks

| Clock | Answers | API |
| --- | --- | --- |
| Measurement time | Which readings a computation reads | windows; `Input.valid_from` / `valid_to` |
| Epochs | When the engine applied a change | receipts, epochs, the change feed |

Use measurement time to choose data. For example, "tank 3 is anoxic from
14:32" is an input span that starts at 14:32.

Use epochs to audit. Each epoch records which requests it applied and which
plan was active. Every read can be pinned to an epoch with
`query(..., epoch=)`, `versions` or `epochs`. See [measurement time and epochs](../concepts/model.md#two-clocks).

## How an epoch works

An epoch takes up to `epoch_requests` requests from the inbox. It then:

1. Applies their mutations and plan activations. If there are several
   activations, the last one is used.
2. Finds the groups that read a changed key.
3. Evaluates those groups, in dependency order.
4. Compares the results with the stored rows.
5. Commits the differences in one transaction.

[Follow one correction through an epoch](../concepts/epochs.md#inside-one-epoch).

The committed differences form the **change feed**. Read it with
`changes(epoch, ordinal)`. The cursor is exclusive. Each row has a weight: +1
adds a row and −1 removes one. A correction is a −1 for the old row and a +1
for the new row.

## What the integrator controls

- **The plan.** It lists every operator: function, window, parameters and
  inputs. Each input is a stream, a role and a measurement-time span.
- **When to activate a plan.** Activations go through the inbox with data, in
  order.
- **Waiting.** A receipt means the request is stored. `read_after(receipt)`
  waits until it is applied and returns a snapshot.
- **Following.** The integrator reads the change feed and stores its cursor.

The integrator cannot use arrival order to choose data. Use input spans.

## Patterns

### Static membership

Each input has one span with no start and no end. Acquirium works this way
today. Its graph has one state, and each rule's query runs against it.

### Point-in-time graph snapshots

The integrator stores versions of its graph. Each version has a timestamp: the
measurement time from which it is true. Rules are plain queries. They never
take a time argument.

1. Version *k* is valid from its timestamp to the next version's timestamp.
2. Run each rule's query against each version.
3. Turn each match into an `Input` whose span is that version's interval.
   - A stream may appear several times in one role, for example when it leaves
     a group and returns.
   - Merge adjacent spans. Spans must not overlap.
4. Activate the plan.

```{figure} ../_generated/diagrams/snapshots-to-spans.svg
:label: fig-snapshots-to-spans
:alt: A table with three measurement-time intervals as columns: up to 14:32, 14:32 to 18:00, and from 18:00. The graph snapshot row reads v1 tank 3 aerobic, v2 tank 3 anoxic, v3 tank 3 aerobic. The aerobic rule's inputs include tank 3's DO sensor until 14:32 and from 18:00. The anoxic rule's inputs include it from 14:32 to 18:00.

Two rules run against three graph versions. A rule does not know whether
"anoxic" came from a static model or from a classifier.
```

Changing a version's timestamp changes the spans. Deleting a version changes
the spans. The next activation recomputes only the windows whose inputs
changed. A static graph is the case with one version.

A span cuts a window. With a switch at 14:32, the 14:30–14:35 bucket is split:

- The aerobic rule's bucket reads tank 3's readings from 14:30 to 14:32.
- The anoxic rule's bucket reads them from 14:32 to 14:35.

A rule never reads data from the other side of a version boundary. Its window
can therefore cover less than its declared size. A Python function sees how
much it got:

- `window_start_ns`, `window_end_ns`: the window's full extent.
- On each input, `span_start_ns`, `span_end_ns`: the part of the window inside
  that input's span.

```python
do = [i for i in context["inputs"] if i["role"] == "do"]
covered = sum(i["span_end_ns"] - i["span_start_ns"] for i in do)
if covered < 0.8 * (context["window_end_ns"] - context["window_start_ns"]):
    return {"mean": empty()}  # too little of the window to trust
```

Native functions do not check coverage. A native mean over a partial bucket is
the mean of the readings in it.

### Feedback through the integrator

A derived result can change the graph. The changed graph changes the plan.

```{figure} ../_generated/diagrams/integrator-loop.svg
:label: fig-integrator-loop
:alt: A loop of four boxes. Escapement sends signed changes to the change feed, where a classifier reports tank 3 anoxic at 14:32. The integrator writes a graph version timestamped 14:32, which it may later replace or delete. The integrator then compiles the plan, evaluating every rule's query once per snapshot into inputs with valid_from and valid_to, and activates that plan on Escapement.

The engine receives only a new plan. The integrator owns the graph, the
timestamps and the decision to re-plan.
```

Rules for this loop:

- **No cycles through the graph.** A rule gated by a fact must not feed the
  computation that writes that fact. Otherwise each plan can trigger another.
  The engine rejects cycles within a plan. The integrator must reject cycles
  through the graph.
- **Debounce state changes.** Each state change adds spans to the plan. A
  classifier that switches often produces a large plan.
- **Expect corrections to propagate.** Suppose late data moves the switch from
  14:32 to 14:20:
  1. The classifier's output changes.
  2. The integrator moves the graph version's timestamp.
  3. The spans change.
  4. The engine recomputes the windows between 14:20 and 14:32.

### Processing-time barriers

To publish one request before another, submit the first and wait on its
receipt. Then submit the second. Use this to order what readers see. It does
not change which data a computation reads. The final outputs are the same with
or without the barrier.

## Stateful processing

Functions cannot keep state between calls. Build state in one of three ways.
Choose by asking: must the result be the same for any arrival order, and does
it depend on everything before it?

### Same result for any order: state inside the engine

Compute the state from a window. For example, refit a model over a rolling
lookback.

- A correction refits only the windows that read it.
- Each refit costs a full fit over the window.
- Late data is never ignored. A late reading inside the lookback is used.
- To apply the fitted parameters to finer readings, read them in a second
  operator through an [as-of input](../concepts/windows.md#as-of-inputs).

### Same result for any order, built on everything before: a sequential operator

A running total or an integral depends on every earlier reading, which no
bounded window holds. A [sequential operator](../concepts/sequential.md)
evaluates its windows in event-time order and hands each the previous result.

- A late reading or correction repairs every later result it changes, and the
  repair stops where results stop changing.
- A reset period, such as a day, bounds how far a repair can reach.
- The state is the operator's own output, so it is recovered and versioned
  like any derived stream.
- A Python function can be sequential, for filters and recursive estimators
  such as a least-squares fit with a forgetting factor. Its state is what it
  writes, including a text port for a covariance or other model state.

### Result depends on order: a change-feed consumer

Online learning, "first seen" logic and alerting depend on arrival order. Run
them in a consumer of the change feed.

```{figure} ../_generated/diagrams/stateful-consumer.svg
:label: fig-stateful-consumer
:alt: A loop of four boxes. Escapement sends signed changes, which the consumer pages with changes(epoch, ordinal) from its saved cursor. An online model keeps +1 rows after its high-water mark, drops late rows and retractions, updates its weights, predicts, and saves its state and cursor. It ingests its predictions with request IDs built from the feed position, so a replay is a retry rather than a duplicate. The predictions enter Escapement as a source stream.

An online model that ignores late data. The engine stores its predictions as a
source stream.
```

The consumer loop:

1. Read the feed from the saved cursor.
2. For each +1 row on an input stream:
   - If its measurement time is at or before the high-water mark, drop it.
   - Otherwise update the weights, advance the mark and predict.
3. Ingest the predictions with `request_id = f"model:{epoch}:{ordinal}"`.
4. Save the weights, the mark and the cursor together.

Recovery after a crash between steps 3 and 4:

- The consumer restarts from the saved cursor and state.
- It computes the same predictions and sends them with the same request IDs.
- The engine returns the original receipts. Nothing is stored twice.
- This needs a deterministic consumer. Different content under a used request
  ID raises `RetryConflictError`.
- The engine keeps the last `retry_window` request IDs. A consumer must not
  replay further back than that.

```{figure} ../_generated/diagrams/late-reading.svg
:label: fig-late-reading
:alt: A table comparing two approaches over three epochs. Epochs 1 and 2 deliver DO at 10:00 and 10:05; the pure operator fits each window and the feed consumer updates and predicts. Epoch 3 delivers a late reading at 09:58: the pure operator refits every window that reads it, while the consumer drops it because 09:58 is at or before its high-water mark.

One late reading, handled both ways.
```

The two approaches combine. A classifier operator can feed an online model,
and the model's predictions can feed more operators. The engine does not
recompute the predictions themselves. It does recompute the operators that
read them.

## What Escapement does not do

| Not in the engine | Reason | Where it belongs |
| --- | --- | --- |
| Graphs and queries | A plan is a list of streams and spans; any metadata model can produce one | The integrator compiles queries into plans |
| Time-aware queries | Graph versions and spans give the same result with plain queries | The integrator runs each query per version |
| Stream metadata (units, kinds) | The engine stores numbers and text; it does not interpret them | Acquirium's graph |
| Operator state | Replay, correction and parallel evaluation require pure operators | Windowed state, a sequential operator's previous output, or a feed consumer |
| Wall-clock triggers | Results must not depend on when the engine ran | The integrator submits requests on its schedule |

## Open questions

- **Minimum coverage for native functions.** A native function computes over a
  partial window without checking how much of it is covered. An option to
  return nothing below a coverage threshold may be needed.
- **Plan size.** Each span is one input entry. Large plans have not been
  measured.
- **When to re-plan.** On each state change, or in batches. The engine
  supports both.
