# A smaller semantic core

Selected semantic baseline, 2026-10-12. This replaces the asynchronous per-binding scheduler in the earlier design. It preserves corrections, Python functions, graph selection, and tiered history. Operators and disjoint output groups can execute in parallel within one atomic epoch; independently committed components are a later extension. The [first local implementation](docs/reference/api.md) implements fixed buckets and pointwise groups with parallel operator instances, DuckDB publication, metadata-selected inputs, and Python/Arrow execution. Groups within one operator currently execute sequentially; tiering remains future work. Tests establish implementation evidence, not formal verification.

**One abstraction: a materialized function over changing relations.**

The current failure policy isolates operators by default. If an evaluation
fails, its outputs and downstream outputs retain their last successful values,
with a durable failure map committed alongside healthy results. The relation
below describes healthy operators; failed operators retain an earlier input
cut until recovery rebuilds their branch. A database publication remains atomic.

DBSP models database evolution as a sequence of snapshots and their differences. Integration accumulates changes; differentiation produces changes between snapshots. For a snapshot function F, its incremental form is conceptually `D(lift(F)(I(changes)))`. This defines correctness even when the implementation simply recomputes F; efficient delta algorithms are additional optimizations. Relations can use integer-weighted tuples, called Z-sets, to represent insertion and retraction. [DBSP paper, sections 2–4](https://arxiv.org/html/2203.16684v1)

Our proposed application of this model follows. The service maintains a relation snapshot X and a materialized result Y=F(X). One processing epoch accepts a batch of changes dX and must satisfy:

```text
X_new = X_old + dX
dY    = F(X_new) - F(X_old)
Y_new = Y_old + dY = F(X_new)
```

State is keyed observations and resolved metadata. A correction is removal of the complete old row plus insertion of the complete new row. An input adapter resolves conflicting updates and retries before producing these signed changes. Valid observation snapshots retain one current row per logical key; signed intermediate deltas do not permit arbitrary negative multiplicities in stored observations.

Event timestamps are ordinary row fields. Epoch numbers describe processing order. A reading from last year can arrive in today's epoch without moving the epoch counter backwards.

**Two kinds of input, one change model.**

```text
Readings(stream, event_time, sample_key, value, quality)
Input(operator, stream, role, valid_from, valid_to, context)
```

The integrator turns metadata (SPARQL or otherwise) into each operator's input list; the core never evaluates queries or RDF. Activating new input lists recomputes only the groups they affect, because an operator's version names its definition (window, function, outputs) and not its inputs. Each operator's input relation joins readings to its inputs on stream and event-time validity. A graph change and a sensor correction both change this relation.

For a changed input interval, affected historical readings must be discoverable by stream and time. This work can be large; representing the change algebraically does not make it cheap. Canonicalize duplicate matches and declare role cardinality so multiple graph paths do not accidentally multiply a reading's contribution.

The recommended semantics remain effective-time inputs. Reinterpreting older history is represented by editing those validity intervals. Code versions stay immutable within an epoch; a version change rebuilds the affected view before activation.

**One practical primitive: recompute affected output groups and diff.**

For fixed windows, the output group key is `(entity, bucket_start)`. Each group has a pure function over a finite input relation, returning a finite keyed output relation across declared ports. A Polars function, SQL query, or native function may implement it. Empty results retract old rows; stable output keys make one-to-many results comparable.

An operator has two conceptual methods:

```text
affected(old_inputs, new_inputs, input_changes) -> output_group_keys
evaluate(new_inputs, output_group_key) -> complete_output_rows
```

The affected-key method is conservative. Its proof obligation is that output outside the returned groups is unchanged. Falling back to all groups is correct, though potentially expensive. It must include old groups as well as new groups; deleting the last input must still visit a now-empty group and remove its old output. Both old and new metadata participate in finding affected groups.

For each affected key, replace the old group result with `evaluate(new_inputs,key)` and emit their signed difference. Downstream operators receive the difference. If a group is unchanged, no downstream work is necessary. Dependency intervals are how a rolling operator finds affected output-grid keys; they are not a separate durable correctness model.

Example: sensor readings select Room R and bucket 10:00. Recompute the room average as 21 instead of 26, emitting `-(R,10:00,26)` and `+(R,10:00,21)`. A downstream threshold reevaluates that key and retracts its previous alarm. It uses the same primitive.

Arbitrary Python requires declared locality and determinism. DBSP does not infer these properties. Cross-group ranks or global model fitting require a larger dependency domain, possibly the whole relation. Native maintained sums or joins can replace recomputation later when they obey the same change equation.

**One active epoch, one publication frontier.**

The baseline execution loop is:

1. Durably append incoming requests to an inbox with retry identities. Accepted and applied are separate acknowledgements.
2. Take a bounded contiguous inbox prefix as an epoch. Resolve its mutations against the last committed snapshot. Freeze graph/definition versions and the archive manifest for this epoch.
3. Evaluate affected nodes with a dependency-ready parallel scheduler. Each node reads the previous committed snapshot plus staged changes from its completed predecessors in this epoch. Stage results, including deletions; readers continue seeing the previous complete epoch. Downstream readiness requires predecessor completion even when a predecessor emits zero changes.
4. Atomically commit source changes, derived changes, active configuration, output-feed records, and the new applied inbox frontier. Then begin the next epoch.

Compute outside the database writer transaction. The committed semantic state remains fixed while an epoch runs; ingestion only appends to the inbox. Candidate rows may spill to temporary storage, but only the final transaction makes them visible. Archive-manifest switches and definition activations occur at epoch boundaries.

If the process crashes before publication, discard the incomplete epoch and retry the inbox prefix from the last committed state. If it crashes after publication, the applied frontier prevents duplicate application. For recompute-and-diff operators, committed relations are enough to reconstruct execution; there is no hidden authoritative worker state to checkpoint.

This replaces per-binding durable dirty obligations, concurrent publication fencing, root-cause propagation, and branch freshness barriers with an inbox and one applied frontier. Ephemeral affected-key sets and task completion states still exist while computing. Worker attempt tokens reject delayed subprocess replies and are scoped to the active epoch. One active epoch does not mean one active worker.

A query sees a committed epoch. `read(after=receipt)` waits until that receipt's inbox sequence is included in the applied frontier and pins the resulting committed snapshot. Multiple related views are coherent at that snapshot. Event-time completeness is still independent: more readings can arrive later.

**The provenance graph is also the execution plan.**

Record the dataflow's structural provenance so it can be mirrored into the metadata graph. Represent operator instances, input and output ports, streams or partitions, selection definitions, immutable code/model versions, metadata context, and temporal dependency bounds. A template such as "room average" is distinct from its instances for Room A and Room B. Scheduling uses resolved instances and their declared read/write domains.

There are two kinds of provenance:

| Kind | Contents | Use |
| --- | --- | --- |
| Declared dependencies | Everything that may affect an operator: selected streams, selection rules, metadata context, parameters, models, and time/key bounds | Scheduling, invalidation, and conditional independence arguments |
| Execution lineage | Inputs/revisions, operator version, plan and epoch that produced a committed output batch | Explaining and reproducing results |

Observed execution lineage alone cannot prove independence. An empty selection, a sensor currently contributing no readings, or an absence condition can acquire a dependency after a metadata edit. Preserve selection definitions and conservatively re-resolve them at plan boundaries. Missing RDF edges are not evidence that dependencies do not exist; the engine's validated declaration contract supplies the completeness assumption.

Compile the scheduler adjacency/index structures from the validated plan. Workers receive one immutable plan ID and cannot query a changing live graph implicitly. Keep the durable plan in the engine catalog and publish provenance as an immutable per-epoch feed in the core's own types; the integrator mirrors it into its graph idempotently, choosing the representation. A lagging mirror is visible as such; it does not replace the active scheduler plan.

Record execution lineage per committed batch or output range, with observation-level derivations optional. This keeps provenance storage proportional to useful computation records rather than necessarily adding triples for every internal arithmetic operation. Emitting lineage into the graph must not recursively trigger selection changes unless that lineage is explicitly a declared selection input for a subsequent plan/epoch.

**Parallel execution has a simple sufficient condition.**

For ready tasks A and B in a frozen epoch, let R_A/R_B be their complete logical read domains and W_A/W_B their write domains. These domains include operator-owned state if any. A conservative sufficient condition is:

```text
W_A ∩ W_B = empty
W_A ∩ R_B = empty
W_B ∩ R_A = empty
```

Shared reads are allowed. Overlapping input windows do not by themselves create a conflict. Writes to the same output key or undeclared shared mutable Python state do. Ready tasks also require their same-epoch upstream dependencies to have completed; no task may substitute a previous epoch's value for an unfinished predecessor.

Under complete read/write declarations, deterministic functions, and isolated state, task effects commute: applying A then B has the same result as B then A. This is a conditional scheduling argument, not automatic verification of arbitrary Python. Conservative stream-level domains are sufficient first; partition/time domains expose more parallelism when sound declarations are available.

![The running example extended to two rooms: Room R mean changes from 25 to 15 and clears its alarm; Room S mean stays at 20. A building sum waits for both means before replacing 45 with 35. All branches publish together.](docs/_generated/diagrams/parallel-dag.svg)

This figure is generated from [Benitoite source](docs/diagrams/parallel-dag.bon)
by the [book build pipeline](docs/how-to/build-the-book.md).

The two room transforms can run concurrently. Each alarm starts when its own producer completes. The building total waits for both room transforms, even if one returned an empty delta. No level-wide barrier is needed. Fixed-bucket or entity groups within one transform can also run in parallel when they own disjoint output keys and their declared input context is complete. Splitting an undeclared global aggregate by room is not valid.

The scheduler uses a ready queue, pending-predecessor counts, bounded worker slots, immutable staged inputs, and staged output deltas. Completion releases dependent tasks. A failed operator discards its private attempt and blocks its downstream consumers; independent tasks continue. One atomic publication commits raw changes, successful results, retained stale results, and their failure status, under one applied frontier.

**Independent commits are a separate extension.**

Parallel execution provides multicore utilization with the initial consistency model. To let an expensive historical repair in one part of the graph stop delaying unrelated live outputs, partition the DAG into closed computation components, each using the same epoch protocol.

A component has no incoming derived-data dependency from another component, and no shared mutable output/state ownership. Treat dependencies as undirected when identifying these coarse components, after treating immutable external/source snapshots as boundary inputs. Shared read-only sources need not merge components. Conservatively leave a shared derived producer and all its consumers in one component; splitting there would require an explicit versioned message boundary.

A downstream join of two branches puts those branches and the join in the same component for this simple scheme. Many room aggregates feeding one building-wide total may therefore form one component even though much of their execution is parallel. Arbitrary subtrees in a graph are not automatically independently committable.

Each independently committing component needs its own applied input position and access to source snapshots appropriate to that position. Multi-component reads expose a vector of versions or explicitly wait for a common input cut. A transaction affecting several components cannot be promised atomically visible across them without coordination; either accept component-scoped atomicity or couple those components for that transaction. These additions are the cost of independent progress, so the first implementation uses one component with parallel tasks.

Graph changes that add a cross-component dependency require an activation barrier: freeze dispatch, bring affected components to an explicitly compatible input cut, prepare the new plan and any required rebuild, and activate the merged component before resuming. Removing a dependency can split components at a committed cut. Do not infer stable independence from the current RDF shape while allowing its dependency plan to change underneath running work.

**Storage and boundaries.**

Tiered history implements the logical relation read interface. S3/PostgreSQL segments and local overlays must still preserve keyed values, deletions, and snapshot visibility. Moving data between tiers produces zero logical change. The archive handoff protocol in [Decisions and future work](docs/design/future-work.md) remains necessary, but initially one active epoch plus short-lived query pins bounds the number of snapshots that must be retained. Unlimited audit history is optional.

Large backfill imports may be split into explicitly separate input epochs. Each epoch publishes a correct result for its own accumulated inputs; the import is visibly partial until its final receipt is applied. A single correction or input change with large fanout must finish all of its affected computation before its epoch publishes. Physical chunking/spilling reduces memory, not the semantic atomicity requirement. Restart may repeat that unfinished work.

Consequences of this simplification:

- A slow Python function, unavailable archive segment, or expensive metadata repair delays the entire applied frontier. Ingestion can continue only within bounded inbox capacity.
- A failed transform remains in the committed DAG with explicit failure status. Its downstream consumers do not execute against retained stale results. Recovery recomputes that branch from current inputs, including missed deletions.
- One expensive atomic update cannot be made low-latency merely by reducing the ingestion batch size.
- A large staging commit and redoing unfinished epochs may become expensive. Resumable staging and the independently progressing components described above are later extensions if measured workloads need them.

**Minimal implementation.**

Implement five components: durable inbox/current relations, graph-to-input/provenance adapter, affected-group operators, dependency-ready parallel epoch evaluator, and atomic publisher/query frontier. Start with pointwise and fixed-bucket Python transforms, then add finite rolling output grids and SQL using the same evaluation contract. The archive protocol in [Decisions and future work](docs/design/future-work.md) is a later backend milestone.

Correctness can be shown by induction over epochs and the DAG: a correct previous snapshot, sound affected-group selection, exact recomputation for affected groups, and atomic publication imply a correct next committed snapshot. This is a conditional argument, not proof of the implementation. Validate it against independent full recomputation, shuffled input batches, deletion of the last group member, simultaneous reading/input changes, and crashes around commit.

For parallel execution, randomize task completion order and compare against serial evaluation. Include a diamond join, a predecessor emitting no delta, shared raw inputs, overlapping rolling input context with disjoint outputs, rejected duplicate output ownership, and a graph edit that changes the dependency structure. The eight-step correction/deletion scenario in the demos is an additional oracle.

The starting invariant is: every committed epoch is a complete materialization of the applied input relations under its recorded definitions. Parallel computation is part of the baseline; independent component commits are the scoped extension. Both retain the same materialized-function abstraction.
