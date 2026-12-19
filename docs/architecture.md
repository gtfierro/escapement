# Architecture

A temperature probe recorded 210 at noon and 22 at 12:05 UTC. The operator
corrects noon to 21. Which results need to change, and when can a reader
trust them?

Assume a plan with two calculations. The first publishes a mean at the
start of each five-minute bucket. The second publishes 1 if that mean
exceeds 25 and 0 otherwise. Both are current before the correction.

## Follow one write

Acquirium resolves the probe's identity and compiles transform declarations
into a plan. Escapement works with stream names, bound inputs, windows and
functions. It can apply a correction without asking the application to
resubmit the plan.

Keep three numbers separate. **Event time** identifies the observation
within a stream. A **receipt sequence** gives the write's position in the
durable request log. An **epoch** identifies a published state of the
store. Several requests can share one source epoch, and a later pass can
publish derived changes without another write.

| What has happened? | Noon reading | Noon mean | Noon alarm |
| --- | ---: | ---: | ---: |
| Before the write | 210 | 210 | 1 |
| Admission has logged the request, before publication | 210 | 210 | 1 |
| The epoch driver has published the source correction | 21 | 210 | 1 |
| The evaluator has published the completed live pass | 21 | 21 | 0 |

Each row describes what a new snapshot can see at that stage. An existing
snapshot keeps its original view. A fast evaluator can finish before the
writer gets a chance to look at the intermediate state.

## Find the windows by working backwards

A calculation normally asks which readings a window needs. Repair starts
with the opposite question. Given a changed reading, which anchors could
have read it? The engine intersects the changed times with each binding's
valid span, maps those times back through the role's read interval and
combines overlapping ranges. It then applies activity bounds and the
window's anchor rules.

For the mean, the bucket starting at noon owns `[12:00, 12:05)`. Only
that bucket reads noon. The 12:05 reading belongs to the next bucket.

Now change the example to a rolling point calculation every five minutes
with ten minutes of lookback. Its input interval includes both endpoints.
For a reading at noon to be visible, the anchor must satisfy
`anchor − 10 min ≤ noon ≤ anchor`.

| Anchor | Reads | Includes noon? |
| --- | --- | --- |
| 11:55 | 11:45 through 11:55 | No |
| 12:00 | 11:50 through 12:00 | Yes |
| 12:05 | 11:55 through 12:05 | Yes |
| 12:10 | 12:00 through 12:10 | Yes |
| 12:15 | 12:05 through 12:15 | No |

With activity restricted to `[12:05, 12:10)`, only 12:05 qualifies.
It still reads back to 11:55. This is why a day of scores can need a
month of input. [Windows](windows.md) gives the rules for other reaches,
driving inputs and grids.

## Propagate only the differences

Back in the bucket example, the evaluator compares the complete result
owned by the noon window with its stored rows. It stages the changed mean
in a temporary view. The alarm reads 21 from this view in the same pass,
while outside readers still see the previous pair. The evaluator publishes
the differences, progress records and evaluation cursor together.

Two variations explain why a preview gives potential downstream work.

- Correct 21 to 20. The mean changes again. The alarm runs and still
  returns 0. A calculation that reads only the alarm has no work to do.
- Delete noon's only reading. The bucket loses its driving input. The
  engine removes the old mean, and an alarm driven only by that mean
  loses its output too. The next bucket survives.

A calculation that reads its own earlier output can carry a change into
later windows. The same comparison determines when propagation stops.
See [Execution](execution.md) for the scheduling and budget rules.

## Choose what to wait for

For a Python engine write returning `receipt`, choose the snapshot based
on the question the caller needs to answer.

| Question | Call |
| --- | --- |
| What did the source epoch contain? | `engine.snapshot(after=receipt, derived=False)` |
| Has the evaluator reached that request? | `engine.snapshot(after=receipt)` |
| Have the associated background builds progressed as far as they can? | `engine.snapshot(after=receipt, built=True)` |

Check `snapshot.describe(["alarm"])` on the **same snapshot** used to read
the result, substituting the actual output stream name. A derived stream
with `behind=None` is current through `snapshot.evaluated`. A failed or
paused calculation can still be behind when a build wait returns. Its
readers can be held too. The [freshness guide](freshness.md) explains
how to interpret the first unfinished anchor, called the frontier.

## Build and recover

Installing a new mean over years of history creates a different problem.
The engine divides history into slices and advances a frontier as each
slice publishes. Live passes can keep the completed portion current.
If a build overlaps live changes, the evaluator reconciles its results
before publishing them.

An explicit recomputation can revisit two disjoint weeks *behind* the
frontier. Moving the frontier back would lose the distinction between
the weeks and the gap. The store records the remaining ranges for each
request and instance. A pass commits its progress with its output, so
a restart can resume the unfinished ranges.

The [store](storage.md) keeps recent rows and metadata in DuckDB and
sealed spans in Parquet. A correction to sealed history can be visible
before maintenance rewrites a file. Snapshot reads combine the published
versions for the selected epoch.

## Find the implementation

Paths are relative to `crates/escapement/src/`.

| Question | Start here |
| --- | --- |
| How is a request validated, logged and applied? | `admission.rs`, `driver.rs` |
| How do changed times become candidate windows? | `repair/anchors.rs`, `geometry/` |
| Where are results compared and stale rows removed? | `repair/instance.rs` |
| Who orders live work and publishes completed builds? | `repair/pass.rs`, `evaluator.rs` |
| Where is unfinished work tracked? | `repair/build.rs`, `recompute.rs` |
| How do readers pin a view and inspect freshness? | `query.rs`, `leases.rs` |
