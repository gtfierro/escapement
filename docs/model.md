# Data and plans

## Readings

A **stream** is a named sequence of readings. A **reading** is either a finite
64-bit float or a UTF-8 string at a key `(stream, time)`, where `time` is an
event time in UTC nanoseconds. A stream holds at most one reading per instant.

Streams have two kinds:
- **source** streams, written by requests;
- **derived** streams, written only by the engine.

A **write request** puts keys (replacing existing values), deletes keys, or
deletes time ranges `[start, end)`. Writing a key's current value changes
nothing. Other requests activate plans, publish catalogs, or retry failed
instances.

## Event time and epochs

Every reading has two independent clocks:

- **Event time** ($\tau$): when the plant measured it. Decides which windows
  read it.
- **Epoch** ($e$): when the engine published it. Epochs are numbered
  monotonically as batches of requests commit.

Late readings are never dropped. A reading measured at 09:00:50 can arrive in
epoch 3 after 10:00:00 arrived in epoch 2; it lands at its event time and
dirties whatever reads that time.

```text
epoch 2:  ──[09:00:10 = 20]──────────────────[10:00:00 = 24]──► event time
epoch 3:  ──[09:00:10 = 20]──[09:00:50 = 33]─[10:00:00 = 24]──►
                               ▲ late arrival
```

## Versions and snapshots

The store keeps every value a key has held as an immutable **version**:

```text
(stream, time, since, until) -> number | text
```

`since` is the epoch that wrote the version; `until` is the epoch that
replaced or deleted it (`NULL` while current).

A **snapshot** pins an epoch $E$. Reading a key as of $E$ returns the unique
version with `since <= E` and (`until IS NULL` or `E < until`):

```text
epoch:      1         2         3         4
key k:      |--- 20 --|--- 21 --|--- 25 --------►
           since=1   since=2   since=3
           until=2   until=3   until=NULL

snapshot(2) ──► 21   (since <= 2 < until)
snapshot(3) ──► 25   (since <= 3, until is NULL)
```

A reader holding epoch 2 keeps seeing epoch 2 regardless of later epochs.
Nothing is locked or copied.

## Plans

A **plan** declares what to compute in three relations:

```text
Template { id, function, window, roles, ports, annotations }
Instance { template, key, parameters, outputs, annotations, active_from, active_until }
Binding  { template, instance, role, stream, valid_from, valid_to, context }
```

- **Template**: one calculation, written once. Names a Python **function**
  (pinned by source SHA-256 digest), a **window** shape
  ([next chapter](windows.md)), input **roles**, and output **ports**.
  (A `freshness` field from earlier plans is accepted and ignored.)
- **Instance**: applies a template to one group (e.g. one tank) with its own
  `parameters`. **Owns** one derived stream per port; every derived stream has
  exactly one owner. Optional **activity bounds** `[active_from, active_until)`
  limit which window anchors exist ([windows](windows.md#activity-bounds)).
- **Binding**: connects a stream to one role of one instance over event times
  `[valid_from, valid_to)` (either end may be open), with free-form `context`.

```{figure} _generated/diagrams/plan-relations.svg
:label: fig-plan-relations
:alt: One template, tank_mean, is applied by two instances, tank_a and tank_b. Four binding rows feed probes into the instances. Probe 2 has two bindings: to tank_a until 1 March and to tank_b from 1 March. Each instance owns one output stream. The high_alarm instance for tank_a reads tank_a's mean stream through a fifth binding.

A plan for two tanks. Left: template, instance, and binding rows. Right: the stream and instance graph they define.
```

Separating templates, instances, and bindings serves two goals:
1. Instances of one template share code and execution context.
2. Rewiring the plant touches only bindings. Moving `probe_2` from `tank_a` to
   `tank_b` on 1 March ends one binding and starts another; nothing before
   1 March is recomputed.

## Definitions

An instance's **definition** is what determines its computation: its template's
`function`, `window`, `roles`, and `ports`, plus its own `parameters` and
`outputs`. Bindings, activity bounds and `annotations` are excluded.

```text
definition changed ──► rebuild the instance's whole history, in build passes
binding changed    ──► recompute only windows reading the changed span
bounds changed     ──► evaluate windows that become eligible, retract those
                       that stop being eligible
annotations        ──► recompute nothing
```

## The graph

An instance can read a stream another instance owns (`probes -> tank_mean ->
high_alarm`). Instances therefore form a DAG; plans with cycles are refused.
Plans activate via requests in an epoch, and past plans remain readable by
epoch.

A source stream is readable from the epoch that creates it until one
retires it. A derived stream is readable at an epoch only while that
epoch's plan has an instance that outputs it. A snapshot at an earlier
epoch still reads it under that epoch's plan, and a later plan that reuses
the name never exposes the earlier owner's readings.

## Stream identity

A name and a stream are different things. Each stream has an integer
**ID**, fixed for its lifetime and never reused. A name points to at most
one current stream; over time it can point to several, one after another.
`describe` reports the ID a name has at a snapshot.

```text
epoch:    1 ────────── 5 ──────────── 9 ──────────────►
"temp":   stream 4 ────┤  (no stream)  stream 11 ──────►
          put creates   retire(4)       put creates
```

A lifetime ends in one of two ways:

- **An activation drops an output.** The instance's plan no longer names it.
- **A retirement ends a source.** `retire` names each source with the ID the
  caller means. It is refused, and changes nothing, if a name is an output
  (the message names its instance), if the plan in force binds it, or if it
  no longer has that ID. Activate a plan without the bindings first; the
  retirement may queue right behind it.

Ending a lifetime touches only the catalog. At later epochs the name has no
stream, current reads return nothing, and the next put, or a binding in a
later plan, creates a new, empty stream with a new ID. Snapshots of earlier
epochs still resolve the old ID and read its readings, and `changed_since`
reports the whole timeline of the name as changed. Writes admitted before
the retirement are applied first, under the old ID; the retirement gets an
epoch of its own.

Because the ID is part of the request, a retirement cannot outlive its
target. Sent again while the log keeps its identity, it returns its first
receipt. Sent again after that, it names an ID the name no longer has and
is refused, so it can never end a later stream that reused the name. The
readings of an ended ID are reclaimed once retention passes the end
([Storage](storage.md#retired-streams)). PostgreSQL stores keep no
lifetimes and refuse retirements.

## Notation

| Symbol | Meaning |
| --- | --- |
| $s$ | a stream |
| $\tau$ | an event time (UTC nanoseconds) |
| $(s, \tau)$ | a reading's key |
| $[a, b)$ | event times from $a$ inclusive to $b$ exclusive |
| $e$ | an epoch |
| $I^r(\tau)$ | **input set** of role $r$: streams bound to $r$ at $\tau$ |
| $I(\tau)$ | all input sets of an instance, $\bigcup_r I^r(\tau)$ |
| $O$ | **output set**: derived streams the instance owns (one per port) |

A subscript names a specific instance ($I_i(\tau)$, $O_i$). Input sets vary
with $\tau$ because bindings have spans; output sets do not.

Figures draw an instance as a matrix: event time runs right, streams run down.
Rows of $I$ are readable inputs; rows of $O$ are owned outputs.
