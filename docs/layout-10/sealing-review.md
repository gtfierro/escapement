# When to seal a historical span

Design review · 2026-12-13 · [Contract](contract.md) · [Measurements](backlog-2026-12-13.md) · [Release checks](acceptance.md)

**Keep the hybrid layout. Change when the first seal happens.** Publication
makes a write visible. Settlement moves complete eligible epochs into their
owners. Sealing is a separate decision to turn a native span into immutable
groups. A span can stay native while settlement, reads and history advance.
The following changes are proposals for the next experiment.

## Why inactivity alone fails

In the corrected Neutra replay, the shard covering UTC days [20423, 20479)
contained 133,156,635 readings. All 2,167 source receipts were observed by
2,702.6 seconds, through epoch 7906. The shard straddles spans [20388, 20444)
and [20444, 20500). At 3,899.5 seconds, the first sample at generation 969
showed 250 active files, up from 234 two generations earlier. Settlement
was at epoch 7298. **90,417,275 readings from that shard were already
published and still waiting for settlement.** A timer based on publication
could see nearly 20 minutes of inactivity for the finished shard. The
next shard still overlaps the second span. Neither the end of a shard
nor a quiet loader tells us that the span has settled. A timer based
on the last settlement can also expire during a long evaluator pin.

At 75 minutes, 1,618,398,138 archive rows had source observations and
608,535,846 changes were unsettled. Only 12 requests were pending at the
last sample. The physical queue and the admission queue have different
bottlenecks. The [78-step trace](backlog-2026-12-13.md) measured 93.3
output rows per added reading. Merely combining those cuts four at a
time would still write approximately 24.5 rows per added reading if the
same groups were replaced at each fourth boundary.

## First-seal policy

1. **Continue settling.** Keep one change log prefix and one owner per
   key. Respect the evaluator's eligible epoch and all pass pins. A bulk
   load never gets an alternate publication path. A delay in sealing
   must never delay settlement or change a retained answer.
2. **Give a known import an explicit boundary.** Defer first seals for the
   kind and event-time range being loaded. Wait for the last covering
   receipt, including the required evaluation, and settle through that
   boundary before sealing. Release spans as the loader completes their
   full input coverage. An extractor shard can end partway through a span.
   An out-of-order loader can defer to the end of the job. A failed or
   cancelled load must not signal completion. For the first isolated
   comparison, use the existing native-only setting on a fresh store,
   drain it, then reopen with sealing enabled and include the final
   flush in total time. A running service needs an in-process way to
   release the deferral without closing the engine. For an ordered load,
   the loader can report the exclusive event-time boundary through which
   all streams of that kind are complete. Only release spans ending at
   or before that boundary. This keeps the native working set smaller
   than holding the entire archive until the end.
3. **Check the actual unsettled suffix.** Before automatically sealing,
   require that the span is old enough, has no active import covering it
   and has no published changes beyond S for that kind and interval.
   Check in the staging snapshot. For the prototype, compute a set of
   affected spans once per selection round, including deletes. S is the
   last settled epoch. Include even changes still awaiting evaluation. Measure
   this cost on large logs. Avoid a full log scan per candidate. If the
   scan dominates, maintain a per-span latest changed epoch transactionally
   with publication. A fresh write after the decision stays visible in
   the log and follows the normal correction path. No global write fence.
4. **Use quiet time only as a fallback for gaps between batches.** Key
   it by kind and persisted span. Skip a busy span and consider other
   candidates, including the other kind. An idle wake must revisit
   eligible spans without another write. On restart reconstruct pending
   work from durable state and restore any explicit import policy before
   automatic maintenance runs. Forgetting a timer can safely delay a
   seal. Forgetting an unfinished import can reintroduce amplification.
5. **Keep flush bounded.** Work to a fixed target. Flush can bypass an
   optional quiet delay. It cannot override an unfinished import, an
   evaluator pin, disabled sealing or the configured age rule. Report
   deferred spans and their reason. New live traffic must not extend
   the target indefinitely. Preserve the zero-age explicit flush rule
   for eligible partial spans. Closing a store mid-load is distinct
   from declaring an import complete.

At first seal, retain the existing measured stream weights and separate
source and derived groups. If one stream dominates, the current no-split
rule puts a lower bound on the largest file. Existing sealed spans still
use the atomic replacement path. Backfilling **already sealed** data is
a separate control. First-seal deferral cannot help it. Measure that
case before adding another storage tier or introducing a new file format.

## Batch size and space

- Separate the row threshold that wakes the worker from the target rows
  per settlement. Keep whole epochs, including an oversized first epoch.
  The [cut selection query](../../crates/escapement/src/store/duck/upkeep.rs)
  currently recounts the eligible log on every oversized cut. Measure it
  separately before deciding whether per-epoch row counts are necessary.
- The [exclusive generation gate](../../crates/escapement/src/store/duck/generation.rs)
  covers the [swap callback](../../crates/escapement/src/store/duck/settle.rs),
  including native deletes, ordered inserts and log truncation. Measure
  time waiting for the gate and time holding it separately. Stage expensive
  work outside the gate where possible. Four million rows is a trial
  value. A larger cut can reduce repeated work and still harm live latency.
- Give cleanup a bounded turn between cuts. Preserve the generation pin
  test, ownership checks, durable retirement queue and retry behavior.
  The replay sampled 806 retired files and 91.5 GB of total scratch use.
  Scratch fell to 9.4 GB as collection completed. Track retired bytes,
  staged bytes, free space and the oldest blocking generation. A row
  budget cannot bound rewrite bytes. When headroom is insufficient,
  collect safe files first and report the blocked operation before
  staging another large replacement. Never unlink a pinned file.

## Decision test

Use one instrumented release build based on the corrected revision.
Keep the inputs, admission path and wake threshold fixed. Compare early
and deferred first sealing at 1M and 4M cuts, plus a native-only control.
Repeat with input aligned to persisted span boundaries. Isolate each change. Include live-only, bulk-only,
mixed traffic, a paused loader, a restart during load, overlapping
source and derived spans, a held reader and corrections to sealed data.
Activity in another span or kind must not keep completed old spans
native. A stream continually modifying the same span can defer its first
seal. Track native bytes and the age of these deferrals in the mixed run.

Measure through the final flush, cleanup and reopened digest verification.
Require identical values and retained history, zero missing receipts,
eventual drain without another write, and the existing paired commit
latency gate. Record the largest file, output bytes per change, peak
workspace and time to drain. The controlled trial favored 4M early cuts
for elapsed time and deferred sealing for balance and bytes. It bypassed
the automatic scheduler and cannot select a production default.

Evidence is local under `.claude/layout10-validation/59cd657` in the
original checkout. The checkpoint is `4500s.json`. For the shard calculation,
use bulk offers numbered 14074 through 16240 inclusive and sum the rows
whose observed source epoch exceeds 7298 in `full-hybrid/events.jsonl`.
