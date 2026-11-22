# Escapement

Escapement keeps derived time series current as their inputs change.
A gateway can send temperature readings while a dashboard reads the room's
mean. When the gateway corrects a reading, the engine publishes the
correction and the new mean together.

1. [Meet the readings and the room mean](concepts/model.md).
2. [Follow one correction from the inbox to the dashboard](concepts/epochs.md).
3. [Run the room-mean example](tutorials/first-soft-sensor.md).

Escapement is a Rust library with Python bindings. A host application
such as Acquirium chooses the streams and computations. Escapement runs
them and stores their results in DuckDB or PostgreSQL.

The [architecture chapter](concepts/architecture.md) follows the records
through DuckDB, the scheduler, the executor, and the snapshot index. Use
the [Python API reference](reference/api.md) when writing an integration.
