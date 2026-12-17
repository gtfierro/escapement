# Windows

## Definition

A **window** is one evaluation of an instance's function:

- **anchor** $t$: the event time naming the window;
- **body** $B(t)$: the owned interval—every output row lies in $O \times B(t)$;
- **read interval** $R_r(t)$ per role $r$: readings $(s, \tau)$ with
  $\tau \in R_r(t)$ and $s \in I^r(\tau)$.

A body is either a **point** ($[t, t + 1)$, the single nanosecond $t$) or a
**bucket** ($[t, t + w)$ for width $w$).

```text
             ◄─── L ───►◄──── body B(t) ────►◄── A ──►
  input  ────|──────────|════════════════════|───────|────► event time
             t - L      t                   t + w   t + w + A
             ◄───────────── read R(t) ───────────────►
  output ───────────────|════════════════════|────────────►
                        ▲ anchor t (owns B(t))
```

## Reach

A role's **reach** derives $R_r(t)$ from the body (and never changes $B(t)$):

- **Span** $(L, A)$: extends the body $L \ge 0$ earlier (lookback) and
  $A \ge 0$ later (lookahead): $[t - L, t + A]$ for a point,
  $[t - L, t + w + A)$ for a bucket.
- **Latest** $(m)$: the newest reading of **each bound stream** in the role at
  or before $t$, no older than **max age** $m > 0$ (lies in $[t - m, t]$).
  Omitting `max_age` (`None`) searches all the way back: $(-\infty, t]$.

## Anchors and driving roles

A template places anchors in one of two ways:

- **Instant**: at the event times of driving input readings (always point bodies).
- **Grid**: at $o + k\Delta$ for integer $k$, with origin $o$ and step
  $\Delta > 0$. A bucket body uses $\Delta = w$.

A **driving** role's readings create windows; a non-driving role only supplies
inputs to existing windows. Defaults: `Span` drives, `Latest` does not. Every
template needs at least one driving role.

## Existence

The engine only evaluates windows that exist:

- **Instant anchors**: exists at $t$ iff a driving role has a reading at $t$.
- **Grid anchors**: exists at $t$ iff a driving role has a reading in $R_r(t)$.

Non-existent windows have no output. Deleting the last driving reading of a
window removes its stored output without calling the function.

### Activity bounds

An instance may be active only over $[a_0, a_1)$, from `active_from` to
`active_until`, absolute times in nanoseconds; either may be left out. A
window exists only when its anchor $t$ also satisfies $a_0 \le t < a_1$. The
bounds select anchors and change nothing else: a window that exists keeps
its origin, alignment, whole body and every read, including look-back,
look-ahead and `Latest` readings before $a_0$. An instance that reads its
own output starts from empty state at its first eligible window.

Every path applies the same rule: the first build, live passes, corrections,
retries and recovery. A correction that only windows outside the bounds read
evaluates nothing, and builds read no history that only those windows
would read. Changing the bounds is a [rebinding](#bindings), not a
redefinition. Windows that become eligible are evaluated. Those that stop
being eligible have their output retracted without reading inputs. An
instance that reads its own output carries the change forward from there.
Output of windows that stay eligible is kept unless their inputs change.
Readers see the difference like any other change to the instance's output.

Bounds are checked before activation: `active_until` must be after
`active_from`. A DuckDB store holds them from layout 11, and a PostgreSQL
store refuses them (`docs/storage.md`, "DuckDB directory stores").

## Triggers

A change at $(s, \tau)$ **dirties** window $t$ when $s \in I^r(\tau)$ and
$\tau \in R_r(t)$ for some role $r$. Dirty windows are recomputed.

## Reading the figures

Each figure shows two panels on the same streams $\times$ time matrix:

- **Top**: one window $t$. Outlined = read region; solid blue = owned body;
  grey outlines = neighbouring bodies.
- **Bottom**: a change at $\tau$ (diamond). Orange = bodies of dirty windows;
  bar under the axis = span of dirty anchors.

## Pointwise

Reads one reading at $t$; writes one row at $t$ (e.g. calibration offset).

```{figure} _generated/diagrams/window-pointwise.svg
:label: fig-window-pointwise
:alt: Matrix with an input row and an output row. Top panel: window t reads the input reading at t and owns the output at t; other windows sit at the other input readings. Bottom panel: a change at tau dirties only the window at tau.

Pointwise window. Reads and owns $\{t\}$. A change at $\tau$ dirties only $t = \tau$.
```

| Property | Rule |
| --- | --- |
| Anchors | instant: each driving reading |
| Reads / Owns | $R(t) = \{t\}$, $B(t) = \{t\}$ |
| Exists | driving reading at $t$ |
| Change at $\tau$ dirties | $t = \tau$ |

## Lookback at each reading

Pointwise output at each driving reading, reading a lookback $L$ before it
(e.g. one hour of sensor readings at each lab sample).

```{figure} _generated/diagrams/window-lookback.svg
:label: fig-window-lookback
:alt: Top panel: window t, anchored at an input reading, reads the input from t minus L to t and owns the output at t. Bottom panel: a change at tau dirties the windows anchored from tau to tau plus L: here the window at tau itself and the next one.

Lookback window. Reads $[t - L, t]$, owns $t$. A change at $\tau$ dirties existing anchors in $[\tau, \tau + L]$.
```

| Property | Rule |
| --- | --- |
| Anchors | instant: each driving reading |
| Reads / Owns | $R(t) = [t - L, t]$, $B(t) = \{t\}$ |
| Exists | driving reading at $t$ |
| Change at $\tau$ dirties | existing $t \in [\tau, \tau + L]$ |

## Rolling

Point output on a grid, reading $[t - L, t + A]$ around each anchor
(e.g. a 10-minute rolling mean every minute: $\Delta = 1\text{m}, L = 10\text{m}, A = 0$).

```{figure} _generated/diagrams/window-rolling.svg
:label: fig-window-rolling
:alt: Top panel: grid anchors every step. Window t reads the input from t minus L to t plus A and owns the output at t. Bottom panel: a change at tau dirties the grid anchors from tau minus A to tau plus L, here two windows.

Rolling window. Reads $[t - L, t + A]$, owns $t$. Overlapping reads dirty grid anchors in $[\tau - A, \tau + L]$.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + k\Delta$ |
| Reads / Owns | $R(t) = [t - L, t + A]$, $B(t) = \{t\}$ |
| Exists | driving reading in $R(t)$ |
| Change at $\tau$ dirties | grid $t \in [\tau - A, \tau + L]$ |

## Bucket

Tiles the time axis: reads and owns $[t, t + w)$ (e.g. per-minute mean).

```{figure} _generated/diagrams/window-bucket.svg
:label: fig-window-bucket
:alt: Top panel: buckets tile the axis. Window t reads and owns the interval from t to t plus w. Bottom panel: a change at tau dirties only the bucket that contains tau.

Bucket. Reads and owns $[t, t + w)$. A change at $\tau$ dirties only its owning bucket.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + kw$ |
| Reads / Owns | $R(t) = B(t) = [t, t + w)$ |
| Exists | driving reading in $B(t)$ |
| Change at $\tau$ dirties | $t = \mathrm{owner}(\tau) = o + \lfloor (\tau - o)/w \rfloor w$ |

## Bucket with margins

Owns $[t, t + w)$ while reading lookback $L$ and lookahead $A$ on either side
(cleaning, gap filling, resampling).

```{figure} _generated/diagrams/window-margins.svg
:label: fig-window-margins
:alt: Top panel: window t reads from t minus L to t plus w plus A, wider than the bucket it owns, from t to t plus w. Bottom panel: a change at tau near a bucket boundary dirties two buckets: the one containing tau and the one before, whose lookahead reaches tau.

Bucket with margins. Reads $[t - L, t + w + A)$, owns $[t, t + w)$. A change near a boundary dirties adjacent buckets too.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + kw$ |
| Reads / Owns | $R(t) = [t - L, t + w + A)$, $B(t) = [t, t + w)$ |
| Exists | driving reading in $R(t)$ |
| Change at $\tau$ dirties | grid $t \in (\tau - w - A, \tau + L]$ |

## Latest input

Reads the newest reading of each stream bound to the role in $[t - m, t]$ (or
$(-\infty, t]$ when `max_age` is `None`). Typically non-driving: e.g.
temperature drives pointwise windows while setpoint supplies the active
setpoint without creating windows of its own.

```{figure} _generated/diagrams/window-latest.svg
:label: fig-window-latest
:alt: Matrix with temperature and setpoint input rows and an output row. Top panel: window t, created by a temperature reading, reads that reading and the newest setpoint in the interval from t minus m to t; it owns the output at t. Bottom panel: a change to the setpoint at tau creates no window but dirties the existing windows anchored from tau to tau plus m.

Latest input. Window $t$ reads the newest setpoint in $[t - m, t]$. A setpoint change creates no window; it dirties existing windows in $[\tau, \tau + m]$.
```

| Property | Rule |
| --- | --- |
| Anchors / Owns | from the driving role and window shape |
| Reads | newest reading per stream in $[t - m, t]$ (or $(-\infty, t]$) |
| Exists | never because of this role unless declared driving |
| Change at $\tau$ dirties | existing $t \in [\tau, \tau + m]$ (or $[\tau, \infty)$) |

Making a role non-driving avoids spurious windows (e.g. an hourly lab sample
reading 1 Hz sensors would otherwise create 3,600 windows per sample). To
recompute on either stream, mark both `Latest` roles driving; a driving
`Latest` role on a grid requires a `max_age` so its windows terminate.

## Own output

Functions hold no state between calls. Stateful series (like a running total)
read the instance's own output ports $O$ via an `own_ports` role:

- reads strictly before $t$: `[t - L, t)` for `Span(L, 0)` ($L > 0, A = 0$), or
  newest per port in `[t - m, t)` / `(-∞, t)` for `Latest(m)`;
- never drives;
- forces sequential evaluation in anchor order.

```{figure} _generated/diagrams/window-own.svg
:label: fig-window-own
:alt: Matrix with a flow input row and a total output row. Top panel: hourly bucket t reads its flow from t to t plus w and the previous total, the output row at the previous anchor; it owns the bucket on the total row. Bottom panel: a change to flow at tau dirties the bucket that contains tau; each later bucket is dirtied in turn while totals keep changing.

Own output. Window $t$ reads its flow bucket and the latest total before $t$. A change dirties that bucket and propagates forward while totals differ.
```

| Property | Rule |
| --- | --- |
| Anchors / Owns | from the window shape |
| Reads | from $O$, strictly before $t$ |
| Exists | never because of this role |
| Change at $\tau$ dirties | $\mathrm{owner}(\tau)$, then later windows while the own-port input changes |

Resets (such as a daily total) belong in the function: ignore the previous
total at midnight.

## Overlap

Read intervals may overlap; bodies never do. Several windows may read one
reading, but every output key has one owner.

```{figure} _generated/diagrams/window-kinds.svg
:label: fig-window-kinds
:alt: Four readings at 2, 7, 12 and 24 seconds on a timeline from minus 5 to 30 seconds. Pointwise windows sit on each reading. Ten-second buckets tile the axis without overlap. Rolling windows with a ten-second lookback every five seconds overlap, so each reading falls in two of them. The windows that read the reading at 12 seconds are drawn bold: one pointwise window, the bucket from 10 to 20, and the rolling windows anchored at 15 and 20.

Four readings under three window shapes. Bold = windows reading 12 s: one pointwise, one bucket, two rolling.
```

Overlap sets fan-out: correcting 12 s recomputes one bucket, two rolling
windows.

## Bindings

When a binding starts or ends inside a window, each stream is read only over
its bound span.

```{figure} _generated/diagrams/window-bindings.svg
:label: fig-window-bindings
:alt: A matrix with input rows probe_1, probe_2 and probe_3 and output rows tank_a.mean and tank_b.mean, from 14:00 to 15:30. Input rows are shaded by the instance they are bound to. probe_1 is bound to tank_a throughout; probe_3 to tank_b throughout; probe_2 to tank_a until 14:32 and to tank_b after. Tank_a's 14:30 bucket reads probe_1 from 14:30 to 15:00 and probe_2 only from 14:30 to 14:32, and owns tank_a.mean from 14:30 to 15:00.

Probe 2 moves from tank A to tank B at 14:32. Tank A's 14:30 bucket reads probe 1 across the bucket and probe 2 only until 14:32.
```

The function receives each input's full `reads` interval and the `covers`
sub-interval bound to it, so it can handle partial coverage. Adding, removing,
or changing a binding (including its `context`) dirties every window reading
the changed span on every affected instance.

## Window arithmetic

Three arithmetic operations drive incremental updates:

| Function | Meaning |
| --- | --- |
| $R_r(t)$ | interval window $t$ reads for role $r$ |
| $\mathrm{readers}_r([a, b))$ | anchors $t$ whose $R_r(t)$ overlaps $[a, b)$ |
| $\mathrm{owner}(\tau)$ | anchor whose body contains $\tau$ |

With body length $|B|$ ($1$ ns for a point, $w$ for a bucket):

| Role | $R_r(t)$ | $\mathrm{readers}_r([a, b))$ (integer anchors $t$) |
| --- | --- | --- |
| Bound `Span(L, A)` | $[t - L,\ t + |B| + A)$ | $a - |B| - A < t < b + L$ |
| Bound `Latest(m)` | $[t - m,\ t + 1)$ (or $(-\infty, t + 1)$) | $[a,\ b + m)$ (or $[a, \infty)$) |
| Own-ports `Span(L, 0)` | $[t - L,\ t)$ | $(a,\ b + L)$ |
| Own-ports `Latest(m)` | $[t - m,\ t)$ (or $(-\infty, t)$) | $(a,\ b + m)$ (or $(a, \infty)$) |

The trigger tables above are this formula applied to $[\tau, \tau + 1)$.

**Soundness invariant:** if window $t$'s output can depend on $(s, \tau)$,
then $t \in \mathrm{readers}_r([\tau, \tau + 1))$.

## The function contract

For every window $t$:

$$
\text{output on } O \times B(t) = f\big(\text{readings in } I^r \times R_r(t)\ \forall r,\ \text{bindings},\ \text{parameters}\big)
$$

A function receives every reading in its window (not a delta), returns the
complete output for $B(t)$, holds no state between calls, and reads no clock.

In return, the engine guarantees:

- **Order independence**: identical readings and plan produce identical output
  regardless of arrival order.
- **Exact corrections**: late, updated, or deleted readings recompute every
  window that reads them.
- **Retroactive plan changes**: a new definition recomputes full history; a
  binding change recomputes its span.

The engine treats functions as black boxes: it finds dirty windows, recomputes
them, and diffs ([next chapter](execution.md)).
