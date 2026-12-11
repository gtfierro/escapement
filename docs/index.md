# Escapement

Escapement keeps derived time series correct. A plant writes sensor readings;
Acquirium declares calculations over them (such as each tank's mean
temperature per minute); Escapement maintains the results as inputs change:

- a reading arrives late, is corrected, or is deleted;
- a sensor moves between groups;
- function code or parameters change;
- a calculation is added or removed.

Each event changes some interval of event time on some stream. The epoch
driver publishes the sources in one atomic epoch; the evaluator then finds
every window that reads the changed interval, recomputes it, keeps only what
differs, and publishes the derived changes in the next. New and redefined
calculations are built in the background, beside the live evaluation.

```text
  source writes / plan changes
              │
              ▼
         durable log ──► epoch driver ──► source epoch ──► tables (DuckDB / Postgres)
                                                │                  ▲        │
                                                ▼                  │    snapshots
                                            evaluator ──► pass epoch  (pin epoch E)
                                             ▲     │  (live passes; build passes
                                             └diff─┘   beside them)
```

## Chapters

1. [Data and plans](model.md): streams, the two clocks, versions, snapshots, and plans.
2. [Windows](windows.md): what each function call reads, owns, and reacts to.
3. [Execution](execution.md): log, source and pass epochs, dirty rule, runs, early cutoff, the budget, and build passes.
4. [Failures and builds](freshness.md): maintenance records and frontiers, holds, failures, retries, and builds.
5. [Storage](storage.md): SQL tables, queries, retention, and backup.
6. [Python API](python.md): runnable example, function contract, plans, and engine lifecycle.
7. [Python API reference](api.md): every class, method, and argument.

Escapement is a Rust library with Python bindings backed by DuckDB or PostgreSQL.
