# Epochs: accept, compute, publish

The [operators chapter](operators.md) explained how one epoch computes its
result. This chapter explains how inputs reach an epoch, how its result becomes
visible, and what happens when something fails. The mechanism is a durable
inbox in front of a single atomic commit.

## Requests, receipts, and the inbox

All input arrives as a **request**. There are two kinds:

| Request | Carries | Python | Rust |
| --- | --- | --- | --- |
| Mutations | up to 10,000 `put` or `delete` operations on source keys | `engine.ingest(source, id, mutations)` | `Request::Mutations` |
| Activation | a complete plan: every operator with its inputs | `engine.activate(id, plan)` | `Request::Activate` |

Submitting a request validates it, writes it to the **inbox** (a DuckDB table),
and returns a **receipt**: the request's position in the inbox sequence. A
receipt means *accepted*: the request is durable and will be applied, even if
the process crashes. It does **not** mean *applied*. The new data is not yet
visible to readers.

Every request has a **retry identity** `(source, request_id)`. Resending the
same payload under the same identity returns the original receipt and adds
nothing to the inbox. Reusing the identity for a different payload is an error.
A gateway can therefore resend a batch until it gets a receipt. The engine
remembers at least the 100,000 most recent identities (`retry_window`).

The engine tracks two frontiers:

- **accepted**: the highest receipt issued, and
- **applied**: the highest receipt included in a published epoch.

Requests between the two are *pending*. Their number is bounded by
`max_pending_requests`, which is how the inbox applies back-pressure.

## Inside one epoch

An epoch takes the oldest pending requests and turns them into one publication.
[](#fig-epoch-pipeline) shows its five stages for B's correction.

```{figure} ../_generated/diagrams/epoch-pipeline.svg
:label: fig-epoch-pipeline
:alt: Five stages left to right, each with the relation it produces. Take prefix reads pending request 3, put B at 2s equals 10. Apply shows candidate rows A 20, B 10 highlighted, and a stale mean 25, with changed keys B at 2s. Evaluate shows mean recomputed to 15 and changed keys B at 2s and mean at 0s. Diff shows four signed changes, minus and plus for B and for mean. Commit lists one DuckDB transaction: append 4 changes, delete request 3, record epoch 2, set applied to 3. A rule marks stages one to four as private and stage five as visible.

The stages of `step()`, shown with the rows each stage produces. Shaded cells
were written by that stage. Stages 1–4 build a private candidate. Readers still
see epoch 1 throughout, and nothing is written to the database. Stage 5 is one
DuckDB transaction followed by swapping in the new snapshot. The set of changed
keys grows as it passes through: first source keys, then each operator's output
keys.
```

1. **Take a prefix.** Read up to `epoch_requests` (default 128) pending
   requests, in inbox order. An epoch always applies a contiguous prefix, so
   "applied through #3" is a complete description of its input.
2. **Apply.** Clone the published snapshot, which is cheap (see
   [](#fig-snapshots)), and apply each request in order. Last write wins within
   the prefix. If several activations appear, the last plan wins, and
   intermediate plans are never visible. Record every changed key.
3. **Evaluate.** Run the plan's DAG over the candidate, as described in the
   [operators chapter](operators.md#which-groups-an-epoch-evaluates). Each
   operator's writes are added to the changed keys, so downstream operators see them.
4. **Diff.** For each changed key, compare the old and new rows. Emit
   `(−old, +new)` where they differ, and nothing where a key changed and then
   changed back.
5. **Commit.** In one transaction, append the signed changes to the change log,
   record the epoch, any activated plan, and which operators ran, delete the
   applied requests from the inbox, and advance the applied frontier. Then make
   the candidate the published snapshot.

## What readers see

Readers never observe stages 1–4. [](#fig-epoch-timeline) shows the same epoch
along a time axis, with one lane per kind of state.

```{figure} ../_generated/diagrams/epoch.svg
:label: fig-epoch-timeline
:alt: A timeline with lanes for durable requests, private workspace, what new reads see, and request frontiers. While request 3 is accepted and computing, the private lane holds B 10 and mean 15 but readers still see epoch 1 with B 30 and mean 25. Across the commit rule, readers see epoch 2 and the applied frontier moves from 2 to 3.

Visibility across a commit. Accepting request #3 moves the accepted frontier at
once. The private workspace then changes, while readers still see epoch 1.
Only the commit rule changes what new reads see and advances the applied
frontier, and both change together.
```

A **snapshot** is an immutable view of one published epoch: every stream's
current rows, the active plan, the epoch number, and the applied frontier.
`engine.snapshot()` returns the latest one. Every read from that object comes
from the same epoch, however many epochs publish afterwards. Reading the room
mean and its alarm from one snapshot can never pair a new mean with an old
alarm.

To read your own writes, wait on the receipt:

```python
receipt = engine.ingest("gateway", "fix-1", [Mutation.put("urn:sensor:b", 2 * SECOND, 10.0)])
snapshot = engine.read_after(receipt, timeout=5.0)   # some epoch with applied ≥ receipt
assert snapshot.value("urn:room:r:mean", 0) == 15.0
```

`read_after` waits for publication; it never runs computation itself. The
snapshot it returns includes your request and possibly later ones.

## Who drives epochs

Epochs run only when something calls `step()`. You have two choices:

| Driver | Use when | Notes |
| --- | --- | --- |
| `engine.step()` | tests, batch jobs, deterministic replays | returns an epoch report, or `None` if the inbox is empty |
| `engine.start()` → `Processor` | a long-running service | a background thread steps whenever work is pending; `wake()` skips the idle poll |

Only one epoch runs at a time, and only one driver may own an engine. Ingestion
and reads stay available while an epoch computes. They take the store lock only
briefly, so a slow Python function delays publication but not acceptance.

## Failure and recovery

The single commit point keeps recovery simple. The published state is always
one complete epoch, and the inbox holds exactly the requests that come after it.

| What happens | Effect | Recovery |
| --- | --- | --- |
| A function raises, times out, or returns malformed rows | The epoch publishes nothing; its requests stay pending | Fix the code or environment, then `processor.retry()` or call `step()` again |
| A request is rejected at submission | No receipt; nothing enters the inbox | Correct the request and resubmit |
| Process crash before commit | The candidate is lost; published state and inbox are intact | Reopen; the same prefix runs again |
| Process crash after commit | The epoch is durable; the applied frontier excludes it from replay | Reopen; nothing to redo |
| Duplicate delivery from a gateway | The same retry identity returns the original receipt | None needed |

No authoritative state lives inside a worker. Functions are pure, and their
inputs are reconstructed from committed relations, so rerunning an unfinished
epoch reproduces it exactly. The price is that a failure blocks the whole
inbox. A failing operator holds up every later request, including unrelated
branches, until it is repaired. The engine has no "skip this request" policy.

## What an epoch costs

Reports from `step()` and from the processor break each epoch into `prepare`
(read the prefix), `compute` (apply, evaluate, and diff), and `publish` (the
transaction). Compute is proportional to the changed keys and the groups they
touch. Publish is proportional to the signed changes it appends. Large
metadata moves and plan redefinitions are the expensive exception, because they
scan the affected streams' history once.
