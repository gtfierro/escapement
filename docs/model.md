# Data and plans

## Readings

A **stream** is a named sequence of readings. A **reading** is a number or
a piece of text at a key. The key is the stream name plus an event time in
UTC nanoseconds, so a stream holds at most one reading at each instant.

A **request** changes readings. It can write a key, replacing any reading
already there, delete a key, or delete a range of time. Writing the value a
key already holds changes nothing.

Streams come in two kinds. Requests write **source** streams. The engine
writes **derived** streams.

## Event time and epochs

Every reading has two times:

- **Event time** is when the plant measured it. It decides which
  computations read the reading.
- **Epoch** is when the engine applied it. An epoch is one batch of requests
  applied together. Epochs are numbered in the order they are published.

The two are independent. A reading measured at 09:00 can arrive in epoch 3,
after readings measured at 10:00 arrived in epoch 2. The engine never drops a
reading for being late. The reading takes its place at its event time, and
results that read that time are recomputed.

## Versions

The engine keeps every value a key has held. Each one is a **version**:

```text
(stream, time, since, until) -> number or text
```

`since` is the epoch that wrote the version. `until` is the epoch that
replaced or deleted it, and is empty while the version is current. A version
never changes after it is written.

## Snapshots

A **snapshot** is an epoch number. Reading a key as of epoch E returns the
version with `since <= E` and no `until` at or before E.

A reader holding epoch 7 keeps seeing epoch 7 however many epochs publish
after it. Nothing is locked or copied.

## Plans

A **plan** says what to compute. It has three parts.

A **template** is one calculation, written once. It names:

- a Python **function**, pinned by a digest of its source;
- a **window**, the span of time one call of the function covers (the
  [next chapter](windows.md) defines windows precisely);
- its **roles**, the named inputs the function reads;
- its **ports**, the named outputs the function writes.

An **instance** applies a template to one group, such as one tank. It has
its own parameters. It **owns** one derived stream per port, and every
derived stream has exactly one owner.

A **binding** connects a stream to one role of one instance, for event times
in `[valid_from, valid_to)`.

```text
Template { id, function, window, roles, ports, freshness }
Instance { template, key, parameters, outputs }
Binding  { template, instance, role, stream, valid_from, valid_to, context }
```

```{figure} _generated/diagrams/plan-relations.svg
:label: fig-plan-relations
:alt: One template, tank_mean, is applied by two instances, tank_a and tank_b. Four binding rows feed probes into the instances. Probe 2 has two bindings: to tank_a until 1 March and to tank_b from 1 March. Each instance owns one output stream. The high_alarm instance for tank_a reads tank_a's mean stream through a fifth binding.

A plan for two tanks. Left: the template, instance and binding rows. Right: the graph of streams and instances they define.
```

## Why plans have three parts

Splitting a plan this way serves two purposes.

First, the engine can call one function for many instances at once, because
instances of a template share code and differ only in data.

Second, the plant changes more often than the code. When probe 2 moves from
tank A to tank B on 1 March, only bindings change: the binding to tank A gets
an end date, and a new binding to tank B begins. Tank A keeps using probe 2
before 1 March, and nothing before that date is recomputed.

## Definitions

An instance's **definition** is everything that determines how it computes:
its template's function, window, roles and ports, plus its own parameters
and outputs. Bindings are not part of the definition.

The distinction controls how much work a change causes:

- A new definition means the calculation itself is different. The engine
  recomputes the instance's whole history.
- A new binding means the inputs are different over the binding's span. The
  engine recomputes only that span.

## The graph

An instance can read a stream that another instance owns. The tank alarm
reads the tank mean, which reads the probes. The instances therefore form a
directed graph, and the engine refuses a plan with a cycle.

A plan takes effect through a request, so it is applied in an epoch like any
other change. Every past plan stays readable by epoch.

## Notation

The rest of the book uses this notation.

| Symbol | Meaning |
| --- | --- |
| $s$ | a stream |
| $\tau$ | an event time |
| $(s, \tau)$ | the key of a reading |
| $[a, b)$ | the event times from $a$ up to, but not including, $b$ |
| $e$ | an epoch |
| $I^r(\tau)$ | the **input set** of role $r$: the streams bound to role $r$ at event time $\tau$ |
| $I(\tau)$ | all of an instance's input sets, $\bigcup_r I^r(\tau)$ |
| $O$ | the **output set**: the streams the instance owns, one per port |

When it matters which instance is meant, a subscript names it: $I_i(\tau)$,
$O_i$.

The input set depends on event time, because bindings have spans. If probe 2
moves from tank A to tank B on 1 March, then $I_A(\tau)$ contains probe 2 only
for $\tau$ before 1 March. The output set does not depend on event time.

Figures draw an instance as a matrix: event time runs across, and streams run
down. The rows of $I$ hold what the instance can read; the rows of $O$ hold
what it writes.
