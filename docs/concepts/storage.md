# Storage and history

A **version** is the value added or removed at a particular epoch. The room
mean at 0 s has one version from epoch 1 (25) and another from epoch 2 (15).
An epoch 1 snapshot reads 25. An epoch 2 snapshot reads 15.

## The durable log

With file-backed DuckDB, the engine stores source writes in the
[inbox](inbox.md). It also records each publication in two tables.
`epochs` records the last request applied in each epoch.
`derived_versions` records changes to operator outputs. For epoch 2, the
inbox contains the correction to B, and the derived versions contain
the new mean of 15.

## Sealing

As the logs grow, Escapement moves published reading versions into
**Parquet blocks**, files beside the database. Each block covers one
stream and UTC day. A **seal** writes these blocks for the published
epochs up to a chosen point. DuckDB keeps a **catalog**, a table that tells
the engine which files to open.

In this example, the latest publication is epoch 2. A later request 4
is still waiting in the inbox. When the caller runs `seal()`, Escapement
writes blocks for the published versions. It then installs their
catalog and trims the covered log rows in one DuckDB transaction.

```{figure} ../_generated/diagrams/seal-epoch.svg
:label: fig-seal-epoch
:alt: A seal takes published history through epoch 2, writes the two room mean versions to Parquet, and commits the block catalog. Request 4 stays in the DuckDB inbox.

Both room mean versions move to the Parquet block. The inbox keeps request 4.
```

The background processor can also start a seal. By default it does so
when the estimated unsealed data reaches 512 MiB or the oldest unsealed
publication reaches six hours. The seal keeps its original cut while
newer epochs can publish. Queries to epochs 1 and 2 still return 25 and 15.

## Reopening

When Escapement reopens the DuckDB file, it reads which epoch was last
published and which blocks contain its history. It loads historical
rows from the blocks as needed. It restores any published rows after
the last seal from the remaining DuckDB log. In this example, epoch 2
is both the latest publication and the latest seal.

```{figure} ../_generated/diagrams/duckdb-seal-recovery.svg
:label: fig-duckdb-seal-recovery
:alt: The reopened engine uses the DuckDB catalog to find the Parquet room mean block. The dashboard can read epoch 2, and the engine keeps request 4 pending in the DuckDB inbox.

On reopen, readers can still open epoch 2 and the driver can still process request 4.
```

New writes to a sealed day go into an in-memory set of changes. Readers
combine those changes with the sealed block, and a later seal folds them
into a replacement block. Keep the database and its adjacent `.blocks`
directory together. See [storage operations](../reference/operations.md#storage-backends).

## Reading history

Use `engine.query(stream, epoch=E)` to see what epoch `E` published.
Use `engine.versions(stream)` to see each value's visibility interval.
`engine.explain(stream, time, epoch=E)` reconstructs the inputs to a
derived reading from that epoch.

## Following the engine

The **change feed** lists published additions and removals in order.
`engine.changes(epoch=E, ordinal=N)` returns rows after the supplied
position. A weight of `+1` inserts a row and `−1` retracts one. Replacing
25 with 15 emits both rows at epoch 2. A consumer can save its last
position in the same transaction as its updates and resume there after a restart.
