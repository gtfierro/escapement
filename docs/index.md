---
title: Escapement
---

# Escapement

A **soft sensor** is a stream computed from other streams: a room's mean
temperature from its thermometers, an alarm from that mean, a building total
from its rooms. Computing one once is easy. Keeping it correct is hard:

- sensors report late,
- gateways resend corrected values, and
- a thermometer moves to another room, so the metadata that said which sensors
  feed which mean changes under the computation.

Escapement is a small embedded engine that keeps derived streams correct as
their inputs change. You declare each computation, its inputs, and the streams
it owns. The engine stores incoming readings, recomputes only what they affect,
and publishes inputs and outputs together. It is a Rust library with Python
bindings, and keeps its state in memory backed by DuckDB or PostgreSQL.

```{figure} _generated/diagrams/overview.svg
:label: fig-overview
:alt: Two writers, a sensor gateway and an integrator, submit requests into the engine's durable inbox. An epoch applies a prefix of requests, evaluates the operator DAG, and diffs rows. An atomic commit publishes to an in-memory snapshot and a DuckDB change log. Applications read the snapshot; feed consumers and debugging tools read the change log.

The system at a glance. Writers submit requests, which are stored before
anything is computed. An *epoch* applies a batch of them, computes privately,
and publishes everything in one commit. Arrow labels name the API calls.
```

The name comes from clockwork. An escapement holds a gear train back and
releases it one tick at a time. The engine does the same with work: requests
wait in a durable inbox and are released in all-or-nothing epochs.

## What it guarantees

After every epoch:

1. **Consistency.** Published outputs equal a fresh evaluation of the declared
   computation over the published inputs, whatever order the inputs arrived in.
2. **Atomic visibility.** Readers see epoch *k* or epoch *k + 1*, never a mix.
3. **Durable acceptance.** A receipt means the request is on disk and will be
   applied. Resending it returns the same receipt.
4. **Work proportional to change.** An epoch re-evaluates only the groups whose
   inputs changed.
5. **History.** Every version of every row is kept. Any derived value can be
   explained by the exact input rows it was computed from.

## What it leaves to you

- **Metadata.** The engine never runs SPARQL. Your code turns metadata into
  each operator's input list.
- **Pure functions.** Functions must be deterministic and read only their
  inputs. The engine cannot check arbitrary Python.
- **Transport.** There is no network service. Other systems follow the engine's
  change feed.
- **Scale.** One process owns one database, and current state fits in memory.

## How to read this book

The **concepts** chapters teach the execution model, one idea per chapter.
Read them in order; they share one running example.

| Chapter | The question it answers |
| --- | --- |
| [The model](concepts/model.md) | What does "correct" mean? |
| [Operators](concepts/operators.md) | What is one computation? |
| [Windows and groups](concepts/windows.md) | Which rows does one function call see? |
| [Incremental evaluation](concepts/incremental.md) | Which calls does a change cause? |
| [Plans and scheduling](concepts/plans.md) | In what order do operators run? |
| [Epochs](concepts/epochs.md) | When do results become visible? |
| [Storage and history](concepts/storage.md) | What is kept, and how do I read it? |

Then:

- **To use the engine,** run [your first soft sensor](tutorials/first-soft-sensor.md)
  and read [using the engine](guide/using-the-engine.md).
- **To look something up,** see the [Python API](reference/api.md) for the
  basic loop, [operations](reference/operations.md) for history, status,
  limits, and storage, and the [function contract](reference/functions.md).
- **For design rationale,** see [the semantic core](../CORE.md) and
  [design and intended use](design/intended-use.md).

## Status

Implemented: a single-node Rust library with Python bindings; pointwise,
fixed-bucket, and rolling windows; native and Python/Polars functions;
corrections, deletions, and metadata changes; parallel operators; atomic
publication in DuckDB or PostgreSQL; history, provenance, and change feeds;
and a background processor.

Not yet: SQL operators, tiered history, a network service, and committing
parts of the DAG independently. See [future work](design/future-work.md).
