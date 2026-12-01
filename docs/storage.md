# Storage

## Tables

The database is the sole store—Escapement keeps no separate in-memory copy of
published readings. It stores ordinary tables in DuckDB or PostgreSQL:

```text
Data:    readings (stream, event_time, value, text, since)   -- current version per key
         history  (stream, event_time, value, text, since, until) -- replaced/deleted versions
         streams  (id, name, kind)                           -- id -> name, source|derived

Plan:    templates, instances, bindings                      -- versioned by (since, until)
State:   maintenance (since, until), staging, staged         -- staleness & async checkpoints
Control: log, log_state, epochs, store_state                 -- inbox, epoch records, pointers
Assets:  modules (by digest), catalogs (by digest)           -- immutable Python & catalog bytes
```

Every reading version lives in **exactly one** of `readings` or `history`.
Separating current rows from history avoids scanning dead versions on current
reads (roughly 20× faster for day-scale scans).

> Note: SQL tables name the columns `event_time` and `value`; the Arrow
> read/write API exposes them as `time` and `number`.

## Queries on versions

| Question | Rows |
| --- | --- |
| Current value | `readings` |
| Value as of epoch $E$ | `readings` where `since <= E` $\cup$ `history` where `since <= E AND until > E` |
| Changes made by epoch $E$ | added: `since = E`; removed: `history` with `until = E` |

Plan rows (`templates`, `instances`, `bindings`) and `maintenance` carry
`since` and `until` epochs the same way, so historical plans and staleness are
plain SQL queries.

## Publication

Each epoch commits in one database transaction:

1. Move every rewritten or deleted key from `readings` to `history` with
   `until = E`.
2. Insert the epoch's new versions into `readings` with `since = E`.
3. Write the `epochs` row, update `maintenance` and `store_state`, and clear
   the applied requests' payloads in `log` (retaining recent request identities
   for deduplication).

```{figure} _generated/diagrams/versions.svg
:label: fig-versions
:alt: The readings and history tables before and after epoch 3 in the tank example. After epoch 2, readings holds probe_1 at 09:00:10, probe_2 at 09:00:40, tank_a.mean at 09:00 with value 21.0 and tank_a.alarm at 09:00 with 0, all since epoch 2, and history is empty. Epoch 3 inserts probe_1 at 09:00:50 with 33.0 and tank_a.mean 25.0, both since 3, and moves the old mean row to history with until 3. A snapshot at epoch 2 still reads 21.0 by combining both tables; a snapshot at epoch 3 reads 25.0.

`readings` and `history` after epochs 2 and 3. Epoch 3 inserts the late reading and new mean (`since = 3`) and moves the old mean to `history` (`until = 3`).
```

Staged async refresh rows live in `staging` / `staged` until a refresh epoch
installs them with the same steps.

## Restart

Opening a store reads `store_state` and resumes from the last published epoch.
Nothing is replayed and no function runs on startup. Pending rows in `log`
become the next epoch's input; an uncommitted epoch leaves no trace.

## Snapshots

Every read runs on a `Snapshot`, which holds a retention lease on its epoch
until dropped:

| Call | Epoch |
| --- | --- |
| `snapshot()` | Latest published epoch |
| `snapshot(epoch)` | Specific epoch $\ge$ retention point |
| `snapshot(after=receipt)` | First epoch including that request (blocks up to `timeout`) |

All reads on one snapshot see that exact epoch, without blocking the driver or
waiting on it.

## Reading readings

```text
snapshot.read(streams, start=None, end=None, limit=None, newest_first=False, values=None)
```

Returns a stream of Arrow record batches (`stream`, `time`, `number`, `text`)
in `[start, end)`, ordered by stream and time:

- `limit` applies **per stream** (one call fetches the latest value of every
  stream with `newest_first=True, limit=1`).
- `values="number"` or `"text"` filters before `limit`.
- Unwritten stream names return zero rows (never `NotFound`). A source stream
  is created on its first put.

The engine returns stored readings as-is; ad-hoc resampling belongs in the
caller's dataframe library, reusable calculations in a template.

## Other reads

| Call | Returns |
| --- | --- |
| `extent(streams, start, end)` | Per-stream `count`, `first`, and `last` time (omits empty/unknown streams) |
| `describe(streams)` | `kind`, owning `instance`, and staleness `behind` (`NotFound` on unknown stream) |
| `plan()` | Active plan JSON as of the snapshot |
| `changed_since(epoch, streams)` | Event-time intervals differing between `epoch` and this snapshot |
| `versions(streams, start, end, after)` | Visible versions (`since`, `until`); with `after`, only versions that began or ended after `after` |
| `changes(after, skip, limit)` | Signed change feed in `(epoch, ordinal)` order |
| `plan_versions(after)` | Plan table rows with `since` and `until` |
| `catalog()` / `catalog_revision` | Opaque application catalog bytes and SHA-256 digest at this epoch |
| `applied` | Sequence of the last request reflected by this snapshot |

## The change feed

Two feeds let downstream consumers replicate or stream changes incrementally:

- **`versions(after=E)`**: every version that began or ended after `E`. Apply
  the rows and advance cursor `E` in one transaction for idempotent replication.
- **`changes(after=E, skip=0, limit=None)`**: the same changes as signed rows
  (`weight = -1` for ended, `+1` for began) ordered by `(epoch, ordinal)` and
  paged directly from storage. Resume after ordinal `k` of epoch `e` with
  `changes(e - 1, skip=k + 1)`.

For epoch 3 of the tank example:

```text
versions(after=2):                      changes(after=2):
  stream       time      val  since until   epoch ord weight stream       time      val
  probe_1      09:00:50  33.0   3    NULL     3    0    +1   probe_1      09:00:50  33.0
  tank_a.mean  09:00     21.0   2      3      3    1    -1   tank_a.mean  09:00     21.0
  tank_a.mean  09:00     25.0   3    NULL     3    2    +1   tank_a.mean  09:00     25.0
```

(`tank_a.alarm` does not appear because it did not change.)

## Retention

By default nothing is deleted and every epoch stays readable.
`engine.prune(before)` advances the **retention point** $H$ and deletes
`history` rows with `until <= H` (versions that ended at or before $H$):

- Current values in `readings` are untouched.
- `snapshot(e)` for $e < H$ raises `Refused`.
- A stale instance whose `reflects < H` recomputes in full on its next run.
- $H$ never advances past any pinned epoch: a live `Snapshot`, an unconsumed
  `Batches` stream, an in-flight refresh, or a stale instance's `reflects`.

```{figure} _generated/diagrams/retention.svg
:label: fig-retention
:alt: Nine published epochs numbered 1 through 9. prune(7) was requested, but a pin at epoch 5 holds the retention point H at 5. Epochs 1 through 4 are pruned (history with until <= 5 deleted, snapshot refused); epochs 5 through 9 remain readable until the pin drops.

Retention and pins. `prune(7)` stops at $H = 5$ while epoch 5 is pinned; once the pin drops, retention can advance to 7.
```

Opening with `history_epochs=N` automates pruning after each published epoch
to retain the last $N$ epochs. A failed prune leaves $H$ unchanged and surfaces
in `status()["prune_fault"]` until a later prune succeeds.

## Direct SQL

Use the snapshot API so epoch and history queries stay identical across
backends. PostgreSQL allows concurrent external SQL readers; DuckDB allows
only the engine's process to open the file. Never write directly to tables—all
mutations must go through engine requests.
