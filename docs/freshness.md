# Failures and builds

## Falling behind

Normally every instance's output reflects the sources at the evaluator's
cursor `G` ([Execution](execution.md#two-kinds-of-epoch)). An instance falls
**behind** when:

- a plan activation adds or redefines it, and it has not been built yet;
- its work in a live pass does not fit the pass's [budget](execution.md#the-budget);
- its function fails;
- an instance it reads is behind.

In every case the engine knows how far the output is current and which epoch
the rest reflects.

## Maintenance records

An instance that is behind carries a **maintenance record**:

```text
Maintenance { definition, reflects, frontier, error }

definition   the definition the stale side was computed under ("" for none)
reflects     the cursor the stale side reflects
frontier     the first anchor not built (the start of time when nothing is)
error = None
      | Failed { kind, message, windows }   the function failed on these anchors
```

The frontier splits the instance's event time in two:

```text
                       sources as of G                    stale
event time ──────────────────────────────────────────┬──────────────────►
instance, no record   ████████████████████████████████████████████████████
instance with record  ███████████████████████████████│░░░░░░░░░░░░░░░░░░░
                                                     frontier
```

**Invariant**, at every published epoch:

- **Before the frontier**, every window holds the current definition applied
  to its inputs as of `G`.
- **From the frontier on**, if `definition` is the current one, every window
  holds its output on inputs as of `reflects` or later. If it is not (the
  instance is new or redefined), nothing is claimed.

An instance with no record is current: in effect its frontier is at the end
of time. Work that cannot be done now moves the frontier back to the first
window not done, which never breaks the invariant. When `G` moves, no record
changes: the built side is always at the shared cursor.

## Holds

An instance that reads an instance with a record is **held**: its frontier is
no later than the first of its own windows that would read its input's stale
side.

```text
cap(B) = min over B's bindings to an output of A that has a record:
           first anchor of B that reads A at or after A's frontier
frontier(B) <= cap(B)
```

A role that reads back two days gets a cap two days behind its input's
frontier, so a window that straddles the input's frontier is computed once,
after the input has been built past it. A held instance keeps being evaluated
before its cap in every live pass; it never computes from its input's stale
side.

## Reasons

`snapshot.describe()` reports, for every derived stream, `behind = None` when
its instance is current at the snapshot's `evaluated`, and otherwise its
`frontier`, `reflects` and the first `reason` that applies:

| Reason | Meaning |
| --- | --- |
| `activating` | A plan activated after `evaluated` adds, redefines or rebinds the instance, and the evaluator has not reached the activation yet |
| `failed` | Its function failed (`kind`, `message`, `windows`); the frontier stays at the first failure until a retry is due |
| `held` | It reads an instance that is behind (`by` lists the failed, building or activating instances upstream), and is built only up to its cap |
| `backfilling` | Its own windows from the frontier on are being built in build passes |

A reader of an `activating` instance reports `held` by it until the
evaluator's pass over the activation gives the instance its record.

## Failures

A function fails if it raises, returns invalid rows/ports, fails to load,
crashes, times out, or exceeds a limit (`kind`: `raised`, `invalid`, `load`,
`crashed`, `timed_out`, `output_limit`, `limit`).

A failure isolates to the failing branch—never the pass:

- The failing instance's frontier moves to its first failed window, if that
  is before its frontier, and its record names the failure. When the
  function named the window it failed on (`raised`, `invalid`), the windows
  before it keep their new results; otherwise (`load`, `crashed`,
  `timed_out`, `limit`) nothing of the pass is kept and the frontier is the
  earliest dirty window.
- **Held** readers downstream keep being evaluated up to their caps, and
  report `held` with the failed instance in `by`.
- Source writes and independent branches publish normally.

```{figure} _generated/diagrams/failure-holds.svg
:label: fig-failure-holds
:alt: A two-branch DAG in one pass. On the top branch, probe_1 publishes, tank_mean/tank_a raises at 09:00 and records Failed with its frontier there, and high_alarm/tank_a is held, built up to its cap, with the windows reading 09:00 waiting. On the bottom branch, probe_3, tank_mean/tank_b, and high_alarm/tank_b evaluate and publish normally.

Failure isolation and holds. `tank_mean/tank_a` fails and holds its downstream alarm at its frontier; `tank_b` and all source writes publish normally.
```

A failure in a build slice is at or after the frontier, so the frontier stays
where it is and the built side keeps getting live work in every pass.

A failed database commit is different: nothing becomes visible. The driver or
the evaluator, whichever was committing, reports it in `status()` (`fault` or
`evaluator_fault`) and tries again after a pause.

## Retries

Because functions are deterministic, a failed instance is not retried every
pass. It is **due** only when:

- a live pass's dirty set meets one of its failed `windows` (or any earlier
  window, if it reads its own output);
- a plan activation changes its definition or bindings;
- `engine.retry(...)` names it, or retries every failed instance.

Transient failures (`crashed`, `timed_out`) are retried once at once on a
solo run before recording a failure.

```text
  Current ──(fn fails)──► Failed ──(input/plan change or retry())──► Backfilling ──► Current
     │                                                                                 ▲
     └──(upstream behind)──► Held ──(upstream built past its windows)──────────────────┘
```

When a failed instance is due, the live pass clears its error, and build
passes continue from its frontier, paying only for the windows that changed
while it was behind.

## Builds

An activation evaluates nothing when it publishes. The evaluator's next live
pass finds it among the epochs after `G`, and:

- gives each **new** or **redefined** instance a record with its frontier at
  the start of time, which build passes then move forward;
- applies a **rebound** instance's changed spans as live work, within the
  budget, or gives it a frontier at the earliest rebound window;
- forgets the records of **removed** instances, which the activation ended.

A removed instance's stream reads as empty from the activation on; a later
plan that outputs it again makes it readable again.

[Build passes](execution.md#build-passes) then run beside live passes until
every frontier is at the end. While they do, writes keep being evaluated in
live passes: each pauses the build, commits, and lets it go on
([figure](#fig-build)). A long build hides only the stale side of the
instances it builds, and `describe` says where each one stands.

To wait for a build, pass `built=True`:

```python
receipt = engine.activate("deploy-2", plan)
snapshot = engine.snapshot(after=receipt, built=True, timeout=600)
```

It returns once `G` has reached the activation and every build in progress
then has ended: each of their instances is built, or stopped by a failure
(`failed`, or `held` behind one). It does not wait for builds that later
requests start. `status()["backfilling"]` counts the instances still to
build, and `status()["evaluating"]` reports the pass in progress.

## Restarts and closing

- **A crash mid-pass loses at most that pass.** Nothing of a pass is visible
  until its epoch commits. On open the evaluator reads `G` and the records
  and starts the next pass from them; the same `(G, H]` gives the same
  results.
- **A crash mid-build resumes at the committed frontiers.** Every build pass
  commits its frontiers with its slices' differences.
- **Closing** with `drain=True` applies every pending request and runs live
  passes until `G` reaches the last source epoch, so derived values reflect
  every applied write. It does not wait for builds. A close without drain
  gives up the pass in progress.
- **Retention** keeps every epoch from the oldest of `G`, the oldest
  `reflects` and the cursor a build in progress read at
  ([Storage](storage.md#retention)).
