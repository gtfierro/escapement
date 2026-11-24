# Escapement

Escapement keeps derived time series correct.

A plant writes sensor readings. Acquirium declares values to compute from
them, such as each tank's mean temperature per minute. Escapement computes
those values and keeps them correct as the inputs change.

Inputs change in four ways:

- a reading arrives late, or is corrected or deleted;
- a sensor moves to a different tank;
- the code that computes a value changes;
- a new calculation is added.

Each of these makes some span of time on some stream different from before,
and every result computed from that span may now be wrong. Escapement finds
those results, recomputes them, and publishes the input change and every
result change together, so no reader sees one without the other.

The chapters build on each other:

1. [Data and plans](model.md): the data, the two clocks, and how
   a calculation is declared.
2. [Windows](windows.md): what one evaluation of a function reads and what
   it writes.
3. [Execution](execution.md): how a change becomes work, and
   how that work moves through the graph of calculations.
4. [Failures and refreshes](freshness.md): what happens when a
   function fails or is too slow to wait for.
5. [Storage](storage.md): the tables, and how readers query them.
6. [Python API](python.md): a runnable example and the API.
7. [Python API reference](api.md): every class, method and argument.

Escapement is a Rust library with Python bindings. It runs inside Acquirium
and stores its data in DuckDB or PostgreSQL.
