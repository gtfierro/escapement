# Escapement

Escapement keeps derived time series correct as readings and calculations
change. Give it a plan that says which sensors each calculation reads,
how to divide time into windows and what each window produces. The engine
maintains those outputs as new readings arrive and old ones change.

For example, a probe correction can change a five-minute mean. If an alarm
depends on that mean, the engine checks the alarm too. If the alarm stays
off, work stops along that path.

## Where to start

| I want to… | Read |
| --- | --- |
| Trace a correction from write to published result | [Architecture](architecture.md) |
| Identify a stream, inspect its history or understand a plan | [Data and plans](model.md) |
| Predict which windows read a value and which rows they own | [Windows](windows.md) |
| Understand scheduling, change propagation and background work | [Execution](execution.md) |
| Diagnose missing or stale results and recover a calculation | [Failures and builds](freshness.md) |
| Open a store, import history, reclaim space or make a backup | [Storage](storage.md) |
| Run a Python example and choose an operation | [Python API](python.md) |
| Check signatures, return types and exceptions | [Python API reference](api.md) |

The Python package `escapement-db` wraps the Rust engine. Its directory
store uses DuckDB and Parquet. The experimental Rust PostgreSQL backend
has a separate layout and supports a subset of the operations.
