# Escapement

Escapement keeps derived time series correct. A plant writes sensor readings;
Acquirium declares calculations over them (such as each tank's mean
temperature per minute); Escapement maintains the results as inputs change:

- a reading arrives late, is corrected, or is deleted;
- a sensor moves between groups;
- function code or parameters change;
- a calculation is added or removed.

Each event changes some interval of event time on some stream. The engine
finds every window that reads that interval, recomputes it, keeps only what
differs, and publishes source and derived changes together in one atomic
epoch.

```text
  source writes / plan changes
              │
              ▼
         durable log ──► epoch driver ──► atomic publish ──► tables (DuckDB / Postgres)
                           ▲       │                                    │
                           └─diff──┘ (cascade until unchanged)     snapshots
                                                                 (pin epoch E)
```

## Chapters

1. [Data and plans](model.md): streams, the two clocks, versions, snapshots, and plans.
2. [Windows](windows.md): what each function call reads, owns, and reacts to.
3. [Execution](execution.md): log, epochs, dirty rule, runs, early cutoff, and parallelism.
4. [Failures and refreshes](freshness.md): failure isolation, holds, retries, and asynchronous refreshes.
5. [Storage](storage.md): SQL tables, queries, change feeds, and retention.
6. [Python API](python.md): runnable example, function contract, plans, and engine lifecycle.
7. [Python API reference](api.md): every class, method, and argument.

Escapement is a Rust library with Python bindings backed by DuckDB or PostgreSQL.
