---
title: Escapement
---

# Escapement

A **soft sensor** is a stream computed from other streams: a room's mean
temperature from its thermometers, an alarm from that mean, a building total from
its rooms. Soft sensors are easy to compute once and hard to keep correct. Sensors
report late. Gateways resend corrected values. A thermometer moves to another
room, and the metadata graph that said which sensors belong to which room changes
under the computation.

Escapement is a small embeddable engine that keeps derived streams correct
as their inputs change. You declare each computation, its inputs, and the streams
it owns. The engine stores incoming readings, recomputes only what those changes
affect, and publishes inputs and outputs together as one consistent snapshot.
It is a Rust library with Python bindings. Its state is held in memory and
persisted in a DuckDB file.

An *escapement* is the clock mechanism that holds a gear train back and releases
it one tick at a time. The engine does the same with accepted work: requests wait
in a durable inbox and are released in discrete, all-or-nothing epochs, and
published state only ever moves forward.

```{figure} _generated/diagrams/overview.svg
:label: fig-overview
:alt: Two writers, a sensor gateway and an integrator, submit requests into the engine's durable inbox. An epoch applies a prefix of requests, evaluates the operator DAG, and diffs rows. An atomic commit publishes to an in-memory snapshot and a DuckDB change log. Applications read the snapshot; feed consumers and debugging tools read the change log.

The system at a glance. Writers submit requests, which are stored durably before
anything is computed. An *epoch* applies a batch of them, evaluates the
computation privately, and publishes everything in one atomic commit. Readers
see either all of an epoch or none of it. Arrow labels name the API calls.
```

The notation is the same in every figure in this book. Square boxes hold data.
Rounded gray boxes perform operations. Cylinders are durable storage. A heavy dark
bar is the commit point, where new state becomes visible.

## What the core guarantees

Each guarantee holds for every published epoch:

1. **Consistency.** The published outputs equal a fresh evaluation of the
   declared computation over the published inputs. It does not matter how many
   corrections, late readings, or metadata changes led there, or in what order
   they arrived.
2. **Atomic visibility.** Source rows, derived rows, the active plan, and the
   applied position in the inbox change together. A reader sees epoch *k* or
   epoch *k + 1*, never a mixture.
3. **Durable, idempotent acceptance.** A receipt means the request is on disk
   and will be applied, even across a crash. Resending a request with the same
   identity returns the original receipt instead of applying it twice.
4. **Work proportional to change.** An epoch re-evaluates only the groups whose
   inputs changed. It never rescans history to handle an ordinary update.
5. **History and explanation.** Every version of every row is kept, and you can
   read any stream as of any past epoch. For any derived value, the engine can
   produce the exact input rows its function received.

These follow from one abstraction, the *materialized function*, and one
mechanism, the *atomic epoch*. The [concepts chapters](concepts/model.md) develop
both.

## What it leaves to you

The core is deliberately narrow. The application keeps responsibility for:

- **Metadata queries.** The engine never runs SPARQL or reads RDF. Your
  integrator turns metadata into each operator's input list and hands the lists
  over in a plan. The engine diffs successive plans.
- **Function correctness.** Functions must be deterministic and must read only
  their declared inputs. The engine validates declarations and outputs, but it
  cannot prove that arbitrary Python obeys them.
- **Transport and side effects.** There is no network service. Notifications,
  sinks, and graph mirrors consume the engine's cursor feeds.
- **Scale.** One process owns one database, and current state fits in memory.

## The abstractions at a glance

| Abstraction | What it is | Read more |
| --- | --- | --- |
| Reading | A number or text at a key `(stream, event time, sample)` | [The model](concepts/model.md) |
| Change | A complete row with weight `+1` (insert) or `−1` (retract) | [The model](concepts/model.md) |
| Input | "Stream *s* plays role *r* for this operator over a time interval" | [Operators and plans](concepts/operators.md) |
| Operator | A list of inputs, a window, a function, and owned output streams | [Operators and plans](concepts/operators.md) |
| Group | The inputs one function call sees, such as one room's 10-second bucket | [Operators and plans](concepts/operators.md) |
| Plan | All operators, each with its inputs; compiled into a DAG | [Operators and plans](concepts/operators.md) |
| Request, receipt | A durable unit of input, and the proof it was accepted | [Epochs](concepts/epochs.md) |
| Epoch | One atomic step from published state *k* to *k + 1* | [Epochs](concepts/epochs.md) |
| Snapshot | An immutable view of one published epoch | [Storage and history](concepts/storage.md) |
| Version, explanation | A row's lifetime across epochs, and why it holds its value | [Storage and history](concepts/storage.md) |

## How to read this book

- **To understand the design,** read the four concepts chapters in order:
  [the model](concepts/model.md), [operators and plans](concepts/operators.md),
  [epochs](concepts/epochs.md), and [storage and history](concepts/storage.md).
  They share one running example, two thermometers in one room, and each is
  built around one or two figures.
- **To use the engine,** run [your first soft sensor](tutorials/first-soft-sensor.md),
  then read [using the engine](guide/using-the-engine.md), a tour of the whole
  API.
- **To look up exact behavior,** see the [API contracts](reference/api.md), the
  [data model and limits](reference/data-model.md), and the
  [repository map](reference/repository-map.md).
- **For the design rationale,** see [the semantic core](../CORE.md) and
  [decisions and future work](design/future-work.md).

## Status

Implemented today: a single-node Rust library with PyO3 bindings, pointwise and
fixed-bucket operators, native and Python/Polars functions, per-operator inputs
with effective-time validity, corrections and deletions, parallel
operator execution, atomic publication in DuckDB, history queries, provenance
feeds, and a background processor.
[Design and intended use](design/intended-use.md) explains how to build on it.

Not yet implemented: SQL operators, pooled Python workers,
tiered or archived history, a network service, and independently committing
parts of the DAG. [Decisions and future work](design/future-work.md) records the
contracts those extensions must keep.
