# Escapement layout 10 · DuckDB with immutable Parquet segments

**Start here.** The delivery target is one working engine that can ingest,
evaluate, seal, correct, compact, back up and reopen a directory store.
The first integrated test must cross a real native/Parquet boundary.
A native-only engine or the SQL prototype alone fails this target.

The initial handoff used layout 9. The integration worktree now uses layout
10 for DuckDB. See the [integration ledger](docs/layout-10/integration.md)
for the current checks, limitations and next milestones.
This branch starts at Step 5 `624ea0030d243bc9cca725f7df998a7a1ac410e4`
and includes the six design and experiment reports and the Python probes
from `641c5692d5bc9f975fbbf7eefbd42076e454ed8f`. Preserve Step 5's separate
worker pool, two build passes in flight, optimistic reconciliation and
manual mode. The old top-level HANDOFF, the generic scaling plan and the
native-only Step 4 sequence predate this assignment. For this run the
user's latest instructions, AGENTS.md and this packet govern the work.

| Read | Purpose |
|---|---|
| [Contract](docs/layout-10/contract.md) | Shared decisions, transactions, locks, lifecycle and public behavior |
| [Assignments](docs/layout-10/agents.md) | One owner per interface or file, deliverables and handoffs |
| [Integration ledger](docs/layout-10/integration.md) | First dispatch, frozen names, test evidence and remaining dependencies |
| [Acceptance](docs/layout-10/acceptance.md) | Reproducible fixtures, crash matrix, commands and release gates |
| [Measured baseline](docs/tiered-storage.md) | SQL experiments, controls, limitations and archive location |
| [Design detail](docs/change-log-design.md) | SQL sketches and open questions from the earlier design. Use the contract where these differ |

## Dispatch

Give the coordinator the following instruction. The worktree on Neutra is
`.claude/worktrees/step-4` relative to the original Escapement checkout.
Run commands below from that worktree, on `scaling/step-4`. The
Acquirium application lives in a separate repository.

> Act as LEAD for the layout 10 implementation in IMPLEMENTATION.md.
> Read AGENTS.md and all three linked planning documents. Keep this
> worktree for integration. Run the preflight, dispatch independent
> assignments using the generated briefs, and own the shared interfaces
> and final evidence. Implement the full DuckDB and immutable Parquet
> path. PostgreSQL behavior is deferred. Do not ship a native-only
> fallback as completion. Work locally, keep commits reviewable and
> report unpassed gates explicitly. Do not push or open a PR.

Generate a complete prompt for any role from the checked-out plan.
The helper only reads the packet and prints text. It does not launch
agents, edit files, or grant permissions.

```sh
uv run --no-cache --offline --no-project scripts/layout10_brief.py --check
uv run --no-cache --offline --no-project scripts/layout10_brief.py --list
uv run --no-cache --offline --no-project scripts/layout10_brief.py LEAD
uv run --no-cache --offline --no-project scripts/layout10_brief.py FILES
```

**Initial decisions.** Use configurable eight-week spans and eight
contiguous stream groups as the first measured comparison. Try a
separate 56-day seal age, 30-day history and a soft one-million-row
settlement trigger. These are proposed defaults. The archive, streaming
and correction cases must all exercise nondefault settings as well.

**First dispatch.** LEAD freezes the integration SHA and opens the
interface work. FILES starts the bundled Parquet smoke fixture, QA writes
the oracle and fault schedule, REPLAY prepares the external harness.
These three can start immediately on the seed. They must incorporate
the interface commit before integrating. LEAD publishes the interface
SHA to everyone. Generate all subsequent briefs at that SHA or a newer
green integration point. A brief includes the actual commit to start from.

Use a fresh branch and sibling worktree for each concurrent editor.
Once the interface commit lands, prepare the READ worker as follows.

```sh
base=$(git rev-parse HEAD)
git worktree add -b layout10/read ../layout10-read "$base"
uv run --no-cache --offline --no-project scripts/layout10_brief.py READ
```

Supply the resulting text and exact worktree path to that agent. Repeat
with distinct names. APP uses the separate Acquirium checkout described
in its brief. No two agents edit the same worktree. If the runtime only
permits three workers plus the lead, use the reduced-concurrency ordering
below. Never share a mutable checkout over two machines. Transfer patches
or commits only via authorized local mechanisms. No credentials in logs.

## Critical path and time budget

Hours are elapsed planning targets from kickoff. Dependencies and evidence
decide when to proceed. The one-day target is aggressive. Start the long
validation as soon as the integrated candidate is stable. A prior build
alone took 3 h 43 min at eight workers, before adding ordinary migration
ingest or the new maintenance load.

| Target | Work in parallel | Required handoff |
|---|---|---|
| 0–2 h | LEAD interfaces and build, FILES capability probe, QA reference cases, REPLAY fixture prep | H0. Exact API and DDL owners agree, offline real Parquet round trip works in the Rust binary, original baseline recorded |
| 2–6 h | CATALOG, FILES, READ, WRITE, ENGINE, DURABLE, QA and API work against H0. SETTLE writes prefix planner and fixtures | H1. On disk, one native and one immutable span, crossing read, late overwrite, tombstone, held iterator, swap, reopen. Rust integration test, no Python substitution |
| 6–11 h | SETTLE and ENGINE connect publication, evaluator pins, retirement and upkeep. FILES and DURABLE integrate physical swap, backup and recovery. API integrates bindings, APP starts consumer tests | H2. Real source and derived epochs through the driver, old and new reads before and after automatic settlement, sealing and compaction. Two in-flight builds and restart pass |
| 11–15 h | QA randomized and crash suites, DURABLE restore and repack, APP migration smoke, REPLAY short mixed trial, LEAD integration and reviews | H3. All functional gates pass on the exact candidate. Start full-scale run by hour 15 if feasible |
| 15–22 h | REPLAY serial full-scale tests. Other hosts run clean builds, API docs, platform and failure checks | H4. Match full data and derived results, receipts, memory, latency and disk evidence. A skipped or unfinished run stays open |
| 22–24 h | LEAD assembles evidence and triages remaining failures | H5. Candidate SHA, green gates, explicit gaps, cutover and rollback report. Repeat affected checks on fixes |

**With three workers.** Start FILES, CATALOG and QA while LEAD handles
contracts and the build. Next assign DURABLE, READ and WRITE. Then
assign SETTLE, ENGINE and QA to integrate the first disk case. Reuse
these lanes for API, APP and REPLAY, with LEAD coordinating fixes.
LEAD starts fixture prep and continuous integration early. This sequence may take longer than one day.
Do not sacrifice file safety, PostgreSQL refusal, history, backup or
restart checks to meet a clock.

## Integration rules

1. LEAD is the only merger. Publish one shared interface commit early,
   including test module declarations, and a short ledger of symbol names,
   file owners and fixture commands. Keep it buildable by extracting
   existing code first. The integration branch may have incomplete work
   between gates. It must never open an old schema as layout 10.
2. Merge small commits in dependency order. Start with schema, physical
   file primitives and read resolution. Next land ordered publication,
   settlement and engine pins. Add upkeep, recovery, backup and bindings
   continuously as their dependencies land. QA and REPLAY deliver tests
   before the implementations they exercise. Merge failing specs together
   with their fixes. No silent no-ops, ignored failures or empty branches
   that return success.
3. LEAD owns changes to a common signature once it is published. A role
   needing a different interface sends an example call, the failing case
   and its proposed contract first. Use child modules and delegation.
   A worker encountering another owner's bug gives that owner the smallest
   reproducer and continues independent work.
4. Commit on private branches with imperative subject and a short prose
   body. Return base SHA, commit list, touched paths, commands, results,
   unfinished work and any assumptions. LEAD records each in the
   [gate ledger](docs/layout-10/acceptance.md#gate-ledger) or the local
   run report. Check git status before integrating. No blanket staging,
   reset, checkout over user changes, push, PR or release.
5. Use a separate Cargo target directory and Python environment per
   worktree. Cross-worktree reuse produced a stale test binary even with
   Cargo's build lock. Coordinate one heavy build at a time on Neutra.
   LEAD can run integrated tests centrally to avoid duplicate C++ builds.
   Limit total CPU and
   memory. On Neutra, budget at most 40 GB for DuckDB, preferably 32 GB.
   Do not overlap resource-heavy builds with timed runs on that host.
6. New work stops at the DuckDB plus Parquet release boundary. Keep the
   store abstraction and a clean future PostgreSQL entry point. No engine
   migration, dual reading of old formats, adaptive tuning, new query
   engine, cloud storage, or PostgreSQL redesign in this sprint.

## Decisions to carry into implementation

Parquet is included in the build and exercised by default in the proposed
configuration. A no-sealing policy is a supported deployment setting.
It does not remove the requirement to implement Parquet. Immutable means
each file is write-once. Corrections, deletions, stream regrouping, range
splits, merging and reclamation use a transactional generation replacement.
The [contract](docs/layout-10/contract.md) distinguishes log settlement,
event-time sealing, retention and physical file lifetime.

The branch is an implementation starting point. Keep the legacy deployment
and its backup intact for rollback. A successful hour-24 demonstration
and permission to replace a running deployment are separate decisions.
