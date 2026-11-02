# Windows and groups

An operator's function never sees a whole stream. It sees one **group**: the
rows that belong together for one result, such as one room's 10-second bucket.
The operator's **window** decides how rows are grouped.

Groups matter for two reasons:

- **They bound a call.** A function reads a finite set of rows, however long
  the history.
- **They bound a change.** A changed reading can only affect the groups that
  contain it. [Incremental evaluation](incremental.md) builds on this.

## Three windows

| Window | One group holds | Output timestamp |
| --- | --- | --- |
| `Pointwise()` | every input row at one exact time | that time |
| `FixedBucket(width_ns, origin_ns=0)` | rows in `[start, start + width)` | the bucket start |
| `Rolling(lookback_ns, step_ns, lookahead_ns=0, origin_ns=0)` | rows in `[t − lookback, t + lookahead]` | `t`, on the grid `origin + k·step` |

[](#fig-windows) groups the same four readings each way.

```{figure} ../_generated/diagrams/windows.svg
:label: fig-windows
:alt: An event-time axis from minus 5 to 30 seconds with readings at 2, 7, 12 and 24 seconds. Pointwise makes one narrow group per reading. FixedBucket of 10 seconds makes buckets 0 to 10, 10 to 20 and 20 to 30, each with its output at the bucket start. Rolling with a 10-second lookback and 5-second step makes overlapping groups at t equals 5 through 30, each reading the 10 seconds up to t and writing its output at t. The groups containing the reading at 12 seconds are bold: one pointwise group, the 10 to 20 bucket, and the rolling groups at 15 and 20.

The same readings under each window. Squares mark where each group's output
row is timestamped. The reading at 12 s (bold) belongs to one pointwise group,
one bucket, and two rolling groups.
```

### Pointwise

One group per timestamp. Use it to combine streams sample by sample, such as
`flow × concentration` at each time both report.

### Fixed buckets

Buckets tile event time with no gaps or overlaps, so each reading belongs to
exactly one. The output lands at the bucket's start: Room R's `[0 s, 10 s)`
mean is stored at 0 s. Buckets are aligned to `origin_ns`, and negative times
work.

### Rolling windows

A rolling window emits a result every `step`, each reading the last
`lookback` (and the next `lookahead`). Both ends of the span are inclusive.
When you compare against Polars or SQL, match that closure rather than a
library default.

Rolling groups overlap, so one reading belongs to several of them. A reading at
`x` belongs to every grid point from `x − lookahead` through `x + lookback`. In
[](#fig-windows), 12 s belongs to the groups at 15 s and 20 s.

That fan-out is what a correction costs. With a ten-minute lookback and a
one-minute step, a correction at noon repairs eleven groups, 12:00 through
12:10. Chained rolling operators add their spans: a three-minute operator fed
by that one repairs 12:00 through 12:13.

## Empty groups

The engine only evaluates groups that exist:

- A grid point or bucket whose span holds **no rows** is not evaluated, and has
  no output. In [](#fig-windows), the rolling group at 0 s does not exist.
- A group whose rows **all went away**, by deletion or a metadata change, *is*
  evaluated once, with no rows. The function returns nothing, and its old
  output is retracted.

There are no timer-driven groups. Nothing is emitted for a bucket because time
passed.

## Partial windows

An input's validity can end in the middle of a window. Suppose B leaves Room R
at 14:32. Room R's 14:30–14:35 bucket then reads B only from 14:30 to 14:32.
The window is *partial* for B.

Native functions ignore this: a mean over a partial bucket is the mean of the
rows it has. A Python function can check coverage. Its `context` carries the
window's extent and each input's span inside it:

```python
covered = sum(i["span_end_ns"] - i["span_start_ns"] for i in context["inputs"])
full = context["window_end_ns"] - context["window_start_ns"]
```

[Design and intended use](../design/intended-use.md#point-in-time-graph-snapshots)
shows a complete coverage check.

## As-of inputs

A window groups rows by their own time, so a slow stream rarely meets a fast
one. A permeability estimated each hour shares a pointwise group with a
five-minute pressure reading only on the hour. An **as-of** role joins them
instead: each of its inputs contributes its latest reading at or before the
group's timestamp, no older than a maximum age.

```python
Operator(
    id="expected-flux",
    inputs=[Input(pressure, "tmp"), Input(permeability, "permeability")],
    outputs={"flux": "urn:expected-flux"},
    window=Pointwise(),
    function=PythonFunction.from_file("functions.py", "expected_flux"),
    as_of={"permeability": 2 * HOUR},
)
```

- **The group's timestamp decides.** A pointwise group reads the latest
  reading at or before its time, a fixed bucket at or before its start, a
  rolling group at or before its grid point. The reading keeps its own
  `event_time_ns`, so a function can see how old it is.
- **One reading per input.** Each input of the role contributes the rows at
  its latest time within `[t − max_age, t]` and its validity, all samples at
  that time. Two inputs in the role contribute one each.
- **As-of roles create no groups.** A group exists because of its other
  inputs. A group with no other rows reads nothing, so a parameter alone
  produces no output.
- **The maximum age bounds a reading's reach.** A reading at `p` is read by
  groups from `p` until the stream's next reading, and no later than
  `p + max_age`. Past that a group reads nothing from the role, as when a
  refit stops running. Without the bound, a stale value would be applied
  without limit.

As-of roles are part of the operator's definition: changing a role's maximum
age needs a new version. They need a Python function, since native functions
read every row of a group alike.

Next: [incremental evaluation](incremental.md) uses groups to decide what an
epoch recomputes.
