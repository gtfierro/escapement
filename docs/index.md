---
title: Softsensor Core
---

# Softsensor Core

Softsensor Core keeps derived sensor streams up to date as observations and
metadata change. You declare a computation, its inputs, and its output streams.
The engine stores incoming updates, recomputes affected results, and publishes a
consistent snapshot of the dataflow.

Start with [How the engine works](explanation/how-the-engine-works.md) for the core
abstraction, or [Your first soft sensor](tutorials/first-soft-sensor.md) to run one.

## Find the document you need

This book follows [Diátaxis](https://diataxis.fr/): learning a system, completing a
task, understanding a design, and looking up a contract are different activities.

| Your purpose | Start here |
| --- | --- |
| Learn by doing | [First soft sensor](tutorials/first-soft-sensor.md), then [live dataflow](tutorials/live-dataflow.md) |
| Complete a task | [Acquirium integration](how-to/acquirium-integration.md), [load experiments](../benchmarks/README.md), [build this book](how-to/build-the-book.md) |
| Understand the design | [The core abstraction](explanation/how-the-engine-works.md), [operators and dataflow](explanation/operators-and-dataflow.md), [runtime and persistence](explanation/runtime-and-persistence.md) |
| Look up exact behavior | [Data model and limits](reference/data-model.md), [API contracts](implementation.md), [bridge contracts](acquirium.md) |
| Find the code | [Repository map](reference/repository-map.md) |

## What exists today

The implementation is a single-node Rust library with Python bindings, a numeric
Acquirium bridge, and a background processor. It supports metadata-selected inputs,
pointwise and fixed-bucket functions, late observations, corrections, deletions,
parallel operator execution, and durable atomic publication in DuckDB.

All current relations fit in memory. SQL transforms, rolling windows, pooled Python
workers, tiered history, a network service, and a complete Acquirium server cutover
are future work. The [design archive](explanation/design-history.md) preserves
earlier proposals without presenting them as current behavior.
