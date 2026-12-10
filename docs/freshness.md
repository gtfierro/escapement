# Failures and refreshes

## Falling behind

Normally every instance's output matches the latest published inputs. An
instance falls **behind** when:

- its function fails;
- an upstream synchronous instance it reads is behind;
- its template is asynchronous and refreshes in the background.

In every case the engine tracks which earlier epoch the instance's stored
output reflects.

## Maintenance records

An instance that is behind carries a **maintenance record**:

```text
Maintenance { definition, reflects, frontier, error }

frontier = None                               nothing built: the whole output is behind
         | Some(t)                            backfilling: every anchor before t is built
error = None
      | Failed   { kind, message, windows }   function failed on these anchors
      | Rejected { reader, message }          a sync reader failed on a refresh
```

**Invariant:** at every published epoch, an instance's stored output equals
its function applied to its inputs as of `reflects`, under `definition`; with
a frontier, that holds from the frontier on, and the windows anchored before
it are current. A backfill that has run no slice has its frontier at the
earliest time.

Current instances have no record. The reason an instance is behind is derived
in order:

| Condition | Reason |
| --- | --- |
| `error` is `Failed` or `Rejected` | Own failure, or refresh rejected by a reader |
| Has a frontier | Backfilling |
| Reads a synchronous instance with a record | Held |
| Template is asynchronous | Refreshing (not yet up to date) |

## Failures and holds

A function fails if it raises, returns invalid rows/ports, fails to load,
crashes, times out, or exceeds a limit (`kind`: `raised`, `invalid`, `load`,
`crashed`, `timed_out`, `output_limit`, `limit`).

A failure isolates to the failing branch—never the epoch:
- The failing instance discards its new output, keeps its prior stored output,
  and publishes a `Failed` record.
- **Held** downstream synchronous readers are skipped, keep their prior output,
  and record `reflects` with `error = None` so they never mix current and
  stale inputs.
- Source writes and independent branches publish normally.

```{figure} _generated/diagrams/failure-holds.svg
:label: fig-failure-holds
:alt: A two-branch DAG in one epoch. On the top branch, probe_1 publishes, tank_mean/tank_a fails and records Failed while keeping its old output, and high_alarm/tank_a is held and skipped with error None. On the bottom branch, probe_3, tank_mean/tank_b, and high_alarm/tank_b evaluate and publish normally.

Failure isolation and holds. `tank_mean/tank_a` fails and holds its downstream alarm; `tank_b` and all source writes publish normally.
```

A failed database commit is different: nothing becomes visible, and the epoch
driver retries after an exponential backoff.

## Retries

Because functions are deterministic, a failed instance is not retried every
epoch. It retries only when:

- an input to one of its failed `windows` changes (or any earlier window, if
  it reads its own output);
- a plan activation changes its definition or bindings;
- `engine.retry(...)` is called.

Transient failures (`crashed`, `timed_out`) are retried once immediately on a
solo run before recording a failure.

```text
  Current ──(fn fails)──► Failed ──(input/plan change or retry())──► Current
     │                                                                  ▲
     └──(upstream fails)──► Held ──(upstream recovers in same epoch)────┘
```

A retry applies the [dirty rule](execution.md#other-kinds-of-change) from the
record's cut to the current epoch—paying only for what changed while behind.
On success, its record clears and any held downstream instances evaluate in
the same epoch.

## Asynchronous templates

Slow work (e.g. retraining a model over 30 days) would stall live writes if
run synchronously. A template's `freshness` controls this:

- **`synchronous`** (default): evaluated in every epoch that dirties it.
- **`asynchronous`**: never evaluated inside an epoch; updated by a background
  **refresher** thread with its own Python worker pool. Downstream instances
  treat its published output like a source stream (it never holds them).

## Refreshes

The refresher picks the asynchronous instance furthest behind (excluding
instances with errors or held by a behind synchronous input, and respecting
`refresh_interval`):

1. Pins the latest published epoch $P$ and applies the dirty rule from
   `reflects` to $P$. (Per-instance epoch limits do not apply to refreshes.)
2. Evaluates dirty windows in memory while live epochs keep publishing. (If
   closed or crashed mid-refresh, the next attempt starts fresh from the
   current published epoch.)
3. Appends the completed replacement as an Arrow IPC refresh request in the
   durable `log` (at most one pending at a time so refreshes cannot starve
   writes).
4. A dedicated epoch installs the queued rows, updates `reflects` to $P$ (or
   clears the record if nothing it reads changed since $P$), and evaluates
   synchronous readers—all in one transaction.

```{figure} _generated/diagrams/refresh.svg
:label: fig-refresh
:alt: A timeline of epochs 10 through 14 carrying live writes. Below it, a background refresh of an asynchronous trainer pins epoch 10, computes its output while epochs 11, 12 and 13 publish normally, and then appends a publication request. Epoch 14 applies it: the new model becomes visible, the trainer's record reflects epoch 10, and the synchronous scorer that reads the model is re-evaluated and published in the same epoch.

Background refresh. Live epochs 11–13 publish unimpeded while the trainer computes as of epoch 10; epoch 14 installs the new model and re-evaluates its synchronous scorer atomically.
```

## Rejected refreshes

A refresh publishes with its synchronous readers or not at all. If a
synchronous reader fails on the refreshed output:
- the refresh's output is not installed; old output and reader outputs stay intact;
- the asynchronous instance gets a `Rejected { reader, message }` record.

A rejected refresh retries when `retry()` is called, the plan changes the
instance or rejecting reader, or new inputs dirty the instance. If the plan
redefines an instance while a refresh is in flight, the stale refresh is
discarded and the next refresh uses the new definition.

## Staleness for readers

`snapshot.describe()` reports for every derived stream whether it is current
(`behind = None`) or behind (`reflects` plus `reason`: `"failed"`,
`"rejected"`, `"held"`, or `"refreshing"`).
