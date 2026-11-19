# Epochs

The previous chapters described what one epoch computes. This one describes
the epoch itself: how requests get into it, how its results become visible
all at once, and what happens when it fails.

## Requests and receipts

All input arrives as a **request**. There are two kinds:

| Request | Carries | Python |
| --- | --- | --- |
| Mutations | up to 10,000 puts and deletes on source keys, or deletes of a time range | `engine.ingest(source, request_id, mutations)` |
| Activation | a complete plan | `engine.activate(request_id, plan)` |

Submitting a request validates it, writes it to the **inbox**, and returns
a **receipt** with its request sequence.

A receipt means **accepted**: the request is durable and will be applied, even
after a crash. It does not mean **applied**: readers cannot see it yet.

Making a request durable costs a database commit, which takes milliseconds
however small the request. Requests submitted together share one: concurrent
`ingest` calls are written in one transaction, and `engine.ingest_many(source,
requests)` submits several requests at once. Each request still gets the
receipt, or the error, it would get alone. An activation is always written in
a transaction of its own.

## Retries are safe

Each request has a **retry identity**, `(source, request_id)`. Resending the
same payload under it returns the original receipt and stores nothing new.
A gateway can resend a batch until it gets a receipt, without risk of applying
it twice. Reusing an identity for a different payload is an error.

## Two frontiers

The engine tracks two positions in the inbox:

- **accepted**: the last receipt issued, and
- **applied**: the last receipt included in a published epoch.

Requests between them are **pending**. `max_pending_requests` caps how many
there may be; beyond it, submission fails and the writer must back off.

## Inside one epoch

`step()` turns the oldest pending requests into one publication, in five
stages. [](#fig-epoch-pipeline) follows B's correction.

```{figure} ../_generated/diagrams/epoch-pipeline.svg
:label: fig-epoch-pipeline
:alt: Five stages left to right, each with the relation it produces. Take prefix reads pending request 3, put B at 2s equals 10. Apply shows candidate rows A 20, B 10 highlighted, and a stale mean 25, with changed keys B at 2s. Evaluate shows mean recomputed to 15 and changed keys B at 2s and mean at 0s. Diff shows four signed changes, minus and plus for B and for mean. Commit appends the mean of 15, records epoch 2, and sets applied to 3 in one DuckDB transaction. Request 3 stays in the log. A rule marks stages one to four as private and stage five as visible.

The five stages, with the rows each produces. Stages 1–4 work on a private
copy; readers still see epoch 1. Stage 5 is one transaction.
```

1. **Take a prefix.** Read up to `epoch_requests` (default 128) pending
   requests in inbox order. Always a contiguous prefix, so "applied through
   #3" fully describes the epoch's input.
2. **Apply.** Copy the published snapshot (cheap; see
   [storage](storage.md#in-memory-snapshots-share-structure)) and apply each
   request in order. Within the prefix, the last write to a key wins and the
   last plan wins. Record every changed key.
3. **Evaluate.** Run the plan's DAG over the copy
   ([incremental evaluation](incremental.md), [scheduling](plans.md#running-the-dag)).
4. **Diff.** For each changed key, compare old and new rows. Emit `−old, +new`
   where they differ. A key that changed and changed back emits nothing.
5. **Commit.** DuckDB appends the new derived versions, records the epoch and
   any plan, and advances the applied frontier in one transaction. Then the
   engine swaps in the new snapshot. A file-backed store keeps the applied
   source requests until their epoch is sealed.

## What readers see

Readers never see stages 1–4. [](#fig-epoch-timeline) shows why, with one lane
per kind of state.

```{figure} ../_generated/diagrams/epoch.svg
:label: fig-epoch-timeline
:alt: A timeline with lanes for durable requests, private workspace, what new reads see, and request frontiers. While request 3 is accepted and computing, the private lane holds B 10 and mean 15 but readers still see epoch 1 with B 30 and mean 25. Across the commit rule, readers see epoch 2 and the applied frontier moves from 2 to 3.

Visibility across a commit. Accepting request #3 moves the accepted frontier
at once. The private copy changes while readers still see epoch 1. Only the
commit changes what readers see, together with the applied frontier.
```

A **snapshot** is one published epoch, frozen: every stream's rows, the active
plan, and the applied frontier. Every read through one snapshot comes from the
same epoch, however many publish afterwards. Reading the mean and its alarm
from one snapshot can never pair a new mean with an old alarm.

To read your own write, wait on its receipt:

```python
receipt = engine.ingest("gateway", "fix-1", [Mutation.put("urn:sensor:b", 2 * SECOND, 10.0)])
snapshot = engine.read_after(receipt, timeout=5.0)
assert snapshot.value("urn:room:r:mean", 0) == 15.0
```

`read_after` waits for some epoch whose applied frontier covers the receipt. It
never runs computation itself; something else must drive epochs.

## Who drives epochs

Epochs run only when something calls `step()`.

| Driver | Use for |
| --- | --- |
| `engine.step()` | tests, batch jobs, replays. Returns a report, or `None` if nothing is pending. |
| `engine.start()` → `Processor` | services. A background thread steps whenever work is pending. |

One epoch runs at a time, and one driver may own an engine. Ingestion and reads
continue while an epoch computes, so a slow function delays publication but not
acceptance.

## Failure and recovery

There is one commit point, so recovery has only two cases: the epoch committed,
or it did not.

| What happens | Effect | What to do |
| --- | --- | --- |
| A function raises, times out, or returns bad rows | its outputs and downstream outputs are retained and marked failed or blocked; independent branches publish | fix the cause, then `processor.retry()`, change its input, or activate corrected code |
| A database commit fails | nothing is published; requests remain pending | repair storage, then retry |
| A request is invalid | rejected at submission; no receipt | fix and resubmit |
| Crash before commit | the private copy is lost; state and inbox are intact | reopen; the same prefix runs again |
| Crash after commit | the epoch is durable | reopen; nothing to redo |
| A gateway resends | same retry identity, same receipt | nothing |

Replaying an unfinished epoch gives the same result, because functions are pure
and their inputs come from committed rows. No worker holds state that would
need saving.

The trade-off is freshness: raw readings and healthy results advance while
failed branches keep older values. The snapshot's `failures` map records that
difference. A blocked consumer never runs on stale inputs. Recovery rebuilds
the affected branch from current inputs, including changes and deletions made
while it was blocked, and clears its failure status on success.

The older all-or-nothing evaluation policy is available with
`isolate_failures=False`; under that policy a function error holds the whole
inbox until it is repaired.

## What an epoch costs

Each report splits an epoch into `prepare` (read the prefix), `compute` (apply,
evaluate, diff), and `publish` (the transaction). Compute grows with the changed
keys and the groups they touch. In DuckDB, publish grows with the derived
versions and provenance written.
Rebindings and definition changes are the exception: they scan the affected
history once.

Next: [storage and history](storage.md) covers what the commit writes and how to
read it back.
