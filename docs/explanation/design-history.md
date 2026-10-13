# Design history and future work

The project began with a broader design for independently scheduled bindings,
durable dirty ranges, and tiered history. The later
[semantic core](../../CORE.md) replaced that coordination scheme with a bounded
inbox prefix, parallel DAG computation, and one atomic epoch publication.

Use [How the engine works](how-the-engine-works.md) to understand the implementation
and [the API contracts](../implementation.md) to check what is available. Read
the following documents as earlier proposals, not current interface specifications.

| Document | Why retain it | How to interpret it |
| --- | --- | --- |
| [Earlier architecture](../../DESIGN.md) | Requirements, backend tradeoffs, and the original system design | Per-binding scheduling is superseded; third-party comparisons record the research at the time |
| [Earlier processing contract](../processing.md) | Time geometry, function locality, and the proposed range-repair model | Rolling grids, work leases, and per-binding freshness are not current APIs |
| [Storage and archive proposal](../storage.md) | Archive handoff, version resolution, and failure cases | Its schema is not the implementation's DuckDB migration; tiering is future work |
| [Original milestone](../milestone-1.md) | A concrete correction/deletion acceptance fixture | Interpret the scenario using atomic epochs; the old stale-publication protocol is superseded |

The current core deliberately leaves several capabilities for later: SQL
transforms, rolling windows, archive tiers, worker pools, bounded resumable repairs,
independent component commits, and a network service. Acquirium still needs its
durable source relay, deployment controller, and derived-query routing for a full
cutover. These are separate extensions, not settings hidden in the current engine.
