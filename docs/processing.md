# Processing contract

Historical design: [CORE.md](../CORE.md) now governs scheduling, progress, and publication. This document preserves the earlier design and detailed time/function contracts; per-binding obligations and publication are superseded by atomic epochs with parallel execution.

Status: implementation design, revision 1. These are proposed contracts, not claims about an implemented engine. This document resolves the scheduling and time semantics in [the overview](../DESIGN.md).

**Identifiers and clocks**

- `StreamId`: compact internal integer mapped to a stable external URI.
- `ObservationKey`: `(stream_id, event_time_ns, sample_key)`, with `sample_key=0` by default.
- `CommitSeq`: positive 64-bit sequence allocated inside the single-writer transaction. Ordering matters; gaps are allowed. All mutations in a transaction share a sequence and have a deterministic ordinal if needed.
- `DefinitionVersion`: digest of code/artifacts, locked environment, parameters, schema, dependency geometry, and policies.
- `PlanGeneration`: durable activation token for one complete resolved binding plan. Failed compilation cannot revoke the previous active generation.
- `WorkId`, `AttemptId`: durable job identity and fencing token for a particular worker attempt.

Event timestamps are signed UTC nanoseconds within a validated supported range. Duration arithmetic is checked; reject overflow. Version one uses fixed UTC durations, with no local-calendar or daylight-saving buckets. Event time does not order commits.

Each stream chooses one conflict policy at registration: producer revision per observation key, or last committed write. The engine rejects mixed policies. Under producer revisions, an older revision is a no-op and a conflicting payload at the same revision is an error; deletion also has a revision. Under last-commit-wins, a delayed producer correction can supersede a newer physical reading at the same key by design. Arrival independence assumes the same resolved relation.

Requests carry `(source_id, request_id, payload_digest)`. A repeated ID with the same digest returns its original receipt. Different content with that ID is an error. A request batch cannot contain multiple mutations of the same observation key. Ingest acknowledgements mean durable acceptance, not completed derived processing. Deduplication identities have an explicit retention policy; after expiry, producers must not assume retry deduplication.

**Transformation definition**

A definition comprises selection, grouping key, typed input roles, expected units, output ports and ownership, dependency geometry, alignment/missingness rules, Python entrypoint or SQL text, immutable execution artifact, and resource limits.

Version one numeric inputs use Float64 plus quality flags; reject NaN and infinity at ingest. Valid missing values are represented explicitly through validity/quality, not sentinel numbers. Additional typed stream schemas can follow without changing observation identity. Units are checked and normalized before execution using a versioned conversion policy. Unknown/incompatible units block work; averaging Celsius and kelvin implicitly is invalid.

Each invocation receives a read-only context containing `work_id`, pinned input revision, definition version, graph/binding version, group key, replacement range, input-context range, and output-grid/bucket specification. Wall-clock time, random state, and live graph reads are not implicit inputs. The supplied context must include metadata for selected streams even when they have zero observations, so missingness policies can distinguish absent readings from absent membership.

Every declared port must return a typed table with unique `(event_time_ns, sample_key)` keys. The owning binding/port supplies the output stream identity. Empty tables explicitly remove prior output keys in the replacement range. Missing ports, duplicate keys, wrong schemas, and out-of-range timestamps fail the whole invocation. Output rows outside the replacement range are errors rather than silently published context.

Fixed ports support one-to-many transforms. One-to-one and many-to-one are choices of input grouping. Named streams have a unique active owner. Entity-derived stream IDs are stable hashes of deployment identity, canonical group identity, and port; definition edits and physical sensor replacement preserve that identity. Version one sample keys must be deterministic and stable across retries.

**Time geometry**

Replacement and dirty intervals are always half-open `[start,end)`. A single changed timestamp `s` becomes `[s,s+1ns)`. Store unions of intervals; do not collapse distant changes into one large interval unnecessarily.

| Operator | Input support and output timestamps | Invalidation |
| --- | --- | --- |
| Pointwise | All declared roles at the output timestamp; output keys are declared as anchored to one role or the union/intersection of roles | Changed timestamps, plus existing output keys at those timestamps for deletion |
| Fixed bucket | Input `[b,b+W)`, where `b=origin+floor((s-origin)/W)*W`; output timestamp is `b` | Every bucket intersecting a changed input range |
| Rolling grid | Output grid `t=origin+k*step`; input support is inclusive `[t-L,t+A]` | Grid timestamps in `[a-A,b+L)` for dirty input `[a,b)` |

For rolling output candidates `[u,v)`, fetch `[u-L,v+A)`, then apply the inclusive per-output support predicate. This convention intentionally includes a sample exactly `L` old; transform authors must configure Polars/SQL closure explicitly. Other closures can be added as versioned contracts later. A fixed bucket remains half-open, so an event at 10:05 belongs to the 10:05 bucket, never the 10:00 five-minute bucket.

Example: a noon correction with ten-minute lookback, zero lookahead, and one-minute grid invalidates outputs at 12:00 through 12:10 inclusive. Those outputs require input context from 11:50 through 12:10 inclusive. A pointwise downstream threshold must receive a tombstone if its previous alarm disappears.

An output domain bounds scheduled grid timestamps. Define a deployment start and an observed finite processing horizon. Live horizon advancement is an explicit durable control event, derived from declared source progress or a recorded timer tick. A missing-data detector can therefore emit without a new reading, without exposing an unrecorded `now()` inside Python. The first milestone uses observed buckets only; clock-driven empty buckets are a subsequent feature.

Baseline alignment is exact timestamps or explicitly aggregated fixed buckets. As-of with a finite maximum age is a later finite-dependency operator. Unbounded forward fill, interpolation without neighbor bounds, arbitrary stateful functions, and recursive filters are rejected in baseline declarations. Missingness is explicit: omit output, emit null with quality, or fail the group. Equal weighting by sensor versus weighting by samples is part of the transformation definition.

Compose dirty ranges through the DAG using these same dependency rules. An upstream window of length L followed by a downstream window of length M can spread a correction through L+M. The output-domain intersection must include existing persisted output keys when clearing previously generated values.

**Binding plan activation**

The graph adapter returns a complete snapshot with canonical `(selection, group, role, stream, validity interval, context)` records. Group and stream identities must be stable URIs or canonical application keys; reject unstable blank-node identifiers as durable group identities. Normalize duplicate graph paths to set membership. Validate required role cardinalities and the DAG before staging a plan.

The initial backfill start is the explicitly assumed validity start of the initial graph snapshot. Later changes carry an effective event time; absent one, use the recorded graph publication time. A metadata correction can revise an older validity interval. Persist both effective intervals and the commit sequence at which their interpretation changed. Open-ended validity changes produce finite jobs by intersecting their dependency expansion with the declared output domain and existing output extent; later horizon advances use the new membership.

The baseline uses effective-time membership evaluated at each input observation's event time. A group with no active sensors produces an empty result under the default policy. Old and new binding intervals are diffed. Removed groups retain an empty owner record long enough to clear invalid historical output; disappearing from a graph query never silently abandons stale output.

Activation atomically records the normalized plan, generation, temporal binding changes, ownership, and all affected dirty ranges. In-flight old-generation work is revoked. Use both old and new dependency edges when deriving invalidation so removals still reach former consumers. Whole-history reinterpretation is an explicit repair command with a finite requested extent. Frozen bindings are a deployment option; their graph revision remains inspectable.

The planner conservatively reruns selectors after a published graph change, then compares normalized memberships and transform-visible context. It never assumes a textual predicate index completely captures SPARQL/inference dependencies. Generated RDF lineage is an idempotent projection of committed catalog state through an outbox; its delayed publication cannot change the binding plan that a worker sees.

**Dirty work is an obligation**

Store durable obligations `(binding_id, output_range, cause_seq, plan_generation, reason)`. A cause is a data mutation, graph activation, definition activation, or explicit repair. A binding is clean for a range only when all relevant obligations have been satisfied. A scalar revision is insufficient for independently scheduled live ranges and historical backfill.

At each mutation commit, insert conservative obligations for directly affected bindings and all reachable descendants, applying the dependency geometry. This is done atomically with the mutation in the baseline. It ensures descendants are visibly dirty even before their immediate producer has run. Initial implementation favors correctness over optimizing graph fanout; reject or backpressure operations whose synchronous invalidation exceeds configured admission limits. A future asynchronous invalidator must maintain a separate durable invalidation frontier and block clean/barrier claims until it catches up.

Actual derived deltas also invalidate consumers in their publication transaction. Redundant obligations are safe and may be coalesced. Unchanged outputs do not emit derived deltas, but descendants conservatively marked by the original cause still complete or prove their work unnecessary. Do not clear them merely because a parent produced no changes without recording a valid coverage proof.

Keep at most one in-flight job per binding initially. A job captures revision `R`, generation `G`, a finite replacement interval, and the exact set/range portions of obligations it can satisfy. It may incorporate multiple causes through `R`. New causes after `R` are retained separately even if their ranges overlap. Coalescing must preserve enough cause/range information to remove only the covered obligations at commit.

An obligation can be split into disjoint remaining intervals after a chunk succeeds. The work ledger therefore tracks range coverage, not just a last timestamp. A chunk does not advance a whole-backfill frontier. Prioritize live intervals between chunks of historical work; already executing Python is interrupted only by timeout/cancellation.

**Dispatch and commit algorithm**

1. Choose a ready binding/range. Capture a catalog/data snapshot at `R`. For every derived input, require no pending producer obligation or relevant ancestor obligation through `R` in the expanded input-context range. Newly committed causes must already have descendant obligations. Pin the snapshot and archive manifest together.
2. Persist a job with generation, input revision, captured obligation coverage, output interval, an attempt fencing token, and the binding's current publication serial. Read all roles and prior output keys/values in the replacement interval from the same snapshot, including archive data, outside the writer transaction. Release database read transactions after materializing inputs; version pins protect jobs that read in chunks.
3. Run Python or SQL outside the writer transaction. A worker is allowed one complete result per attempt. A process crash or timeout does not advance progress.
4. Validate the result and prepare its diff against the captured prior outputs. In the writer transaction, check active generation, job state, attempt token, exclusive publication ownership, and unchanged publication serial. If stale, discard the result and retain/reissue the work. Derived streams reject direct ingestion, so all logical changes to owned output pass this fence; archive movement does not change the serial.
5. Append the prepared changed versions and tombstones; append output-feed records; invalidate downstream ranges; complete only the captured obligations covered by this chunk; advance the binding's publication serial. Commit them together, then acknowledge publication. No remote output scan occurs inside this transaction.

With one in-flight job per binding, old results cannot overtake a newer result for that binding. A later raw correction can arrive during execution: the old job may publish provisionally, but that correction's obligation remains and freshness remains dirty. Plan changes revoke the job instead. Once a worker lease expires, increment the attempt token before retry; a late response from the old worker cannot commit.

**Query and freshness contract**

`read(streams, range)` returns committed values at a pinned snapshot, plus active definition/graph versions, pending-range status, and coverage information. It does not claim a common raw-input revision across arbitrary derived branches. Atomically read freshness metadata and data visibility information to avoid a clean status paired with older values.

`read(..., after=receipt, timeout=...)` is a causal freshness barrier: the required generation must be active, invalidation must include the receipt, and no relevant obligation caused at or before its sequence may remain in the transitive dependency support of the requested range. Descendant obligations created by that work must also be complete. Track root-cause coverage through publications, or conservatively require the relevant dependency ranges to be entirely clean at the final snapshot; baseline uses the latter, which may wait longer during continuous input. Return a timeout with pending status instead of success when this cannot be met.

A receipt from an obsolete generation yields `GenerationChanged`, not a claim that its old semantics were processed by new code. A barrier may include newer inputs and is not exact transaction-time travel. It does not prove all physical readings have arrived; event-time completeness is separate and may remain provisional.

**Admission, failures, and bounds**

Each deployment has maximum input bytes, output bytes/rows, execution duration, and per-worker memory allowance. Each service has durable-backlog, worker, archive-I/O, and graph-activation budgets. Exact OS memory enforcement is platform-dependent and must be reported as enforced or advisory. An in-process embedded executor has weaker isolation; service subprocesses are the default.

Target coalescing is 250 ms and maximum eligibility delay is 2 s under available capacity. Persist `first_dirty_at`; later arrivals cannot postpone eligibility indefinitely. There is no unconditional completion guarantee. Timeouts, invalid output, unavailable archive context, or exhausted resources leave the range dirty with a typed error and bounded retry/backoff. Permanent contract failures require definition/configuration repair; do not spin forever.

Physical restart resets running jobs to retryable and fences old attempts. Accepted data and pending obligations survive. Graceful shutdown stops dispatch, allows a configured completion grace, then terminates workers. Only committed results are visible.
