# Failures and refreshes

## Falling behind

So far every instance has kept up: its output always matched the published
inputs. Two things break this:

- a function fails;
- a function is too slow to run inside an epoch.

In both cases the instance falls **behind**: its output matches its inputs
as of some earlier epoch. The engine records which epoch.

## Maintenance records

A **maintenance record** describes an instance that is behind:

```text
Maintenance { definition, reflects, error }

error = Failed   { message, windows }   the function failed on these windows
      | Rejected { reader, message }    a reader failed on a refreshed output
```

`reflects` is the epoch the instance's output matches. The rule: at every
published epoch, an instance's stored output equals its function applied to
its inputs as of `reflects`, under `definition`.

An instance with no record is current. A synchronous instance in steady
state has no record.

## Why an instance is behind

The record does not store the reason. The engine derives it from the plan and
the other records, taking the first case that applies:

| Case | Reason |
| --- | --- |
| The record has an error | Its function failed, or a reader rejected its refresh |
| It reads a synchronous instance that is behind | It is held |
| It is asynchronous | Its refresh has not finished |

## Failures

A function fails when it raises, returns a row outside its windows, runs out
of memory, or times out.

A failure fails the instance, not the epoch:

- the instance's new results are discarded;
- its stored output is kept;
- a record with the error is published with the epoch.

Source data and independent instances publish as usual.

A whole run can fail at once, for example when a worker crashes. The engine
then splits the run by instance and retries each half until it finds the
failing instances. One failing tank does not fail the other tanks in its
run.

A failed database commit is different. Nothing from the epoch becomes
visible. The epoch driver waits and builds the epoch again.

## Holds

An instance is **held** while any synchronous instance it reads from is
behind. A held instance is not evaluated. It keeps its output and gets a
record with no error.

Holding guarantees that no instance computes on a mix of current inputs and
stale ones.

## Retries

Functions are deterministic, so the same inputs fail the same way. The engine
therefore retries a failed instance only when something relevant changes:

- an input to a window it failed on changes;
- an activation changes its definition or bindings;
- someone calls `retry`.

Two exceptions:

- A timeout or crash may be transient, so it is retried once immediately.
- An instance that reads its own output is retried on any change before the
  failing window, because that change may carry forward into it.

A retry applies the
[dirty rule](execution.md#other-kinds-of-change) from the record's cut to the
current epoch. If it succeeds, the record is cleared, and the instances it
held are evaluated in the same epoch. A retry costs only what changed while
the instance was behind.

## Asynchronous templates

Some functions are too slow to run inside an epoch. Retraining a model on
thirty days of data takes minutes, and every write in the plant would wait for
it.

A template's **freshness** controls when it runs:

- **Synchronous** (the default): the instance is evaluated in every epoch
  that dirties it, and the epoch waits for it.
- **Asynchronous**: the instance is never evaluated in an epoch. A separate
  thread, the **refresher**, updates it in the background with its own
  Python workers. Instances that read it treat its published output as a
  source stream.

## Refreshes

A **refresh** brings an asynchronous instance up to date:

1. The refresher picks the asynchronous instance furthest behind and pins
   the latest epoch, P. It applies the dirty rule from `reflects` to P.
2. It evaluates the dirty windows and stores the results in a private table.
   Epochs keep publishing. Readers keep seeing the instance's last published
   output.
3. When done, it appends a publication request to the log. Only one such
   request may be pending at a time, so finished refreshes cannot crowd out
   live writes.
4. The epoch that applies the request installs the staged rows, sets
   `reflects` to P, and evaluates the synchronous instances that read the
   refreshed output, all in one transaction.

```{figure} _generated/diagrams/refresh.svg
:label: fig-refresh
:alt: A timeline of epochs 10 through 14 carrying live writes. Below it, a background refresh of an asynchronous trainer pins epoch 10, computes and stages its output while epochs 11, 12 and 13 publish normally, and then appends a publication request. Epoch 14 applies it: the staged model becomes visible, the trainer's record reflects epoch 10, and the synchronous scorer that reads the model is re-evaluated and published in the same epoch.

A refresh of a model trainer. It reads as of epoch 10 while epochs 11 to 13 publish live writes. Epoch 14 publishes the new model and the scores computed from it.
```

## Rejected refreshes

A refresh publishes with its synchronous readers, or not at all. If a reader
fails on the new output, the epoch publishes none of it:

- the old output stays;
- the readers keep their results;
- the refreshed instance gets a `Rejected` record naming the reader.

A source write is never refused this way, because it is a fact about the
plant. A refresh is the engine's own result, so the engine can refuse it.

If the plan redefines an instance during a refresh, the staged rows are
discarded and the next refresh uses the new definition.

## Staleness for readers

A read returns data as of an epoch. `describe` also reports, for each derived
stream, whether it is current. If not, it reports the epoch the stream
reflects and the reason: the instance's own error, the upstream instance
holding it, or an unfinished refresh.
