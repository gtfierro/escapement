# Windows

## Definition

A **window** is one evaluation of an instance's function. It has three
parts:

- an **anchor** $t$, an event time that names the window;
- a **body** $B(t)$, the interval the window **owns**: every output row it
  returns lies in $O \times B(t)$;
- for each role $r$, a **read interval** $R_r(t)$.

The window reads every reading $(s, \tau)$ with $\tau \in R_r(t)$ and
$s \in I^r(\tau)$, for each of its roles. In the matrix, that is the rows of
$I^r$ over the columns of $R_r(t)$.

A body is either a **point**, the single instant $t$, or a **bucket**,
$[t, t + w)$ for a width $w$. Times are whole nanoseconds, so the instant $t$
is the interval $[t, t + 1)$.

## Reach

A role's **reach** determines its read interval from the body. There are two
kinds:

- **Span** $(L, A)$: the body extended $L$ earlier and $A$ later. For a
  point, $R(t) = [t - L,\ t + A]$. For a bucket, $R(t) = [t - L,\ t + w + A)$.
- **Latest** $(m)$: the role's newest reading at or before $t$, if it is no
  older than the **max age** $m$. It lies in $[t - m,\ t]$.

$L$ is a **lookback** and $A$ a **lookahead**. Reach changes what a window
reads. It never changes what the window owns.

## Anchors

A template places its anchors in one of two ways:

- **Instant** anchors lie at the times of input readings.
- **Grid** anchors lie at $o + k\Delta$ for every integer $k$, given an origin
  $o$ and a step $\Delta$. A bucket of width $w$ uses a grid with
  $\Delta = w$.

## Driving roles

A role is **driving** if its readings create windows. A role that is not
driving only supplies values to windows that already exist.

By default a Span role drives and a Latest role does not. Every template needs
at least one driving role.

## Existence

The engine calls the function only for windows that exist:

- With instant anchors, a window exists at each time a driving role has a
  reading.
- With grid anchors, a window exists when a driving reading lies in its read
  interval.

A window that does not exist has no output. If the last driving reading of a
bucket is deleted, the bucket stops existing and its old output is removed.

## Triggers

A change at $(s, \tau)$ **dirties** window $t$ when the window reads that
key: $s \in I^r(\tau)$ and $\tau \in R_r(t)$ for some role $r$. The engine
recomputes dirty windows. Each window type below states which anchors a
change at $\tau$ dirties.

## Reading the figures

Each window type has a figure with two panels on the same matrix.

- **Top panel:** one window $t$. The outlined region is what it reads. The
  solid blue region is what it owns. Grey outlines are the bodies of other
  windows.
- **Bottom panel:** a change at $\tau$, drawn as a diamond. The orange regions
  are the bodies of the windows it dirties, which the engine recomputes. The
  bar under the axis spans the dirty anchors.

## Pointwise

A pointwise window reads one input reading and writes one output row at the
same time. Subtracting a calibration offset uses it.

```{figure} _generated/diagrams/window-pointwise.svg
:label: fig-window-pointwise
:alt: Matrix with an input row and an output row. Top panel: window t reads the input reading at t and owns the output at t; other windows sit at the other input readings. Bottom panel: a change at tau dirties only the window at tau.

Pointwise window. It reads the instant $t$ and owns the instant $t$. A change at $\tau$ dirties only the window at $\tau$.
```

| Property | Rule |
| --- | --- |
| Anchors | instant: each driving reading |
| Reads | $R(t) = \{t\}$ |
| Owns | $B(t) = \{t\}$ |
| Exists | when a driving reading is at $t$ |
| A change at $\tau$ dirties | $t = \tau$ |

## Lookback at each reading

This window is pointwise, but it also reads a lookback $L$ before each
reading. At each lab sample, for example, it can read the hour of sensor data
before the sample.

```{figure} _generated/diagrams/window-lookback.svg
:label: fig-window-lookback
:alt: Top panel: window t, anchored at an input reading, reads the input from t minus L to t and owns the output at t. Bottom panel: a change at tau dirties the windows anchored from tau to tau plus L: here the window at tau itself and the next one.

Lookback window. It reads $[t - L, t]$ and owns $t$. A change at $\tau$ dirties every existing window anchored in $[\tau, \tau + L]$.
```

| Property | Rule |
| --- | --- |
| Anchors | instant: each driving reading |
| Reads | $R(t) = [t - L,\ t]$ |
| Owns | $B(t) = \{t\}$ |
| Exists | when a driving reading is at $t$ |
| A change at $\tau$ dirties | existing $t \in [\tau,\ \tau + L]$ |

## Rolling

A rolling window sits on a grid and owns one point per step. It reads a
lookback $L$ and a lookahead $A$ around each anchor. A ten-minute rolling mean
written every minute has $\Delta$ = 1 minute, $L$ = 10 minutes, $A = 0$.

```{figure} _generated/diagrams/window-rolling.svg
:label: fig-window-rolling
:alt: Top panel: grid anchors every step. Window t reads the input from t minus L to t plus A and owns the output at t. Bottom panel: a change at tau dirties the grid anchors from tau minus A to tau plus L, here two windows.

Rolling window. It reads $[t - L, t + A]$ and owns $t$. Read intervals overlap, so a change at $\tau$ dirties every grid anchor in $[\tau - A, \tau + L]$.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + k\Delta$ |
| Reads | $R(t) = [t - L,\ t + A]$ |
| Owns | $B(t) = \{t\}$ |
| Exists | when a driving reading lies in $R(t)$ |
| A change at $\tau$ dirties | grid $t \in [\tau - A,\ \tau + L]$ |

## Bucket

A bucket owns one interval of width $w$ and reads exactly that interval.
Buckets tile the time axis. A per-minute mean uses one-minute buckets and
writes one row at $t$.

```{figure} _generated/diagrams/window-bucket.svg
:label: fig-window-bucket
:alt: Top panel: buckets tile the axis. Window t reads and owns the interval from t to t plus w. Bottom panel: a change at tau dirties only the bucket that contains tau.

Bucket. It reads and owns $[t, t + w)$. A change at $\tau$ dirties only the bucket that contains $\tau$.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + kw$ |
| Reads | $R(t) = [t,\ t + w)$ |
| Owns | $B(t) = [t,\ t + w)$ |
| Exists | when a driving reading lies in $B(t)$ |
| A change at $\tau$ dirties | $t = \mathrm{owner}(\tau) = o + \lfloor (\tau - o)/w \rfloor\, w$ |

## Bucket with margins

A bucket with margins owns $[t, t + w)$ but reads a lookback $L$ before it and
a lookahead $A$ after it. Cleaning, gap filling and resampling need this: the
function returns a series inside its bucket, using readings on either side.

```{figure} _generated/diagrams/window-margins.svg
:label: fig-window-margins
:alt: Top panel: window t reads from t minus L to t plus w plus A, wider than the bucket it owns, from t to t plus w. Bottom panel: a change at tau near a bucket boundary dirties two buckets: the one containing tau and the one before, whose lookahead reaches tau.

Bucket with margins. It reads $[t - L, t + w + A)$ and owns $[t, t + w)$. A change near a boundary dirties both neighbouring buckets.
```

| Property | Rule |
| --- | --- |
| Anchors | grid: $o + kw$ |
| Reads | $R(t) = [t - L,\ t + w + A)$ |
| Owns | $B(t) = [t,\ t + w)$ |
| Exists | when a driving reading lies in $R(t)$ |
| A change at $\tau$ dirties | grid $t \in (\tau - w - A,\ \tau + L]$ |

## Latest input

A Latest role reads one value: the role's newest reading at or before $t$. It
usually does not drive, so it adds a value to windows that another role
creates.

For example, a template subtracts the current setpoint from each tank
temperature. Temperature is a driving Span role, so each temperature reading
creates a pointwise window. Setpoint is a non-driving Latest role with max age
$m$.

```{figure} _generated/diagrams/window-latest.svg
:label: fig-window-latest
:alt: Matrix with temperature and setpoint input rows and an output row. Top panel: window t, created by a temperature reading, reads that reading and the newest setpoint in the interval from t minus m to t; it owns the output at t. Bottom panel: a change to the setpoint at tau creates no window but dirties the existing windows anchored from tau to tau plus m.

Latest input. Window $t$ reads the newest setpoint in $[t - m, t]$. A setpoint change creates no window; it dirties existing windows anchored in $[\tau, \tau + m]$.
```

| Property | Rule |
| --- | --- |
| Anchors | from the driving role |
| Reads | the newest reading of the role in $[t - m,\ t]$ |
| Owns | from the window shape |
| Exists | never because of this role, unless it is declared driving |
| A change at $\tau$ dirties | existing $t \in [\tau,\ \tau + m]$ |

A non-driving role saves calls; it does not change results. An hourly lab
sample that reads one-second sensor data would otherwise create 3,600 windows
per output row.

To recompute when either input changes, declare both roles Latest and
driving. A driving Latest role on a grid needs a max age; otherwise its
windows never end.

## Own output

A running total carries state from one window to the next. A function keeps
no state between calls, so the state must be an input: a role can read the
instance's own output set $O$ instead of bound streams.

Such a role:

- reads only output before $t$;
- never drives;
- makes the engine evaluate the instance's windows in anchor order, so each
  window sees the output of the windows before it.

```{figure} _generated/diagrams/window-own.svg
:label: fig-window-own
:alt: Matrix with a flow input row and a total output row. Top panel: hourly bucket t reads its flow from t to t plus w and the previous total, the output row at the previous anchor; it owns the bucket on the total row. Bottom panel: a change to flow at tau dirties the bucket that contains tau; each later bucket is dirtied in turn while totals keep changing.

Own output. Window $t$ reads its bucket of flow and the latest total before $t$. A change dirties the bucket that contains it, then each later bucket while the totals keep changing.
```

| Property | Rule |
| --- | --- |
| Anchors | from the window shape |
| Reads | from $O$: before $t$ only |
| Owns | from the window shape |
| Exists | never because of this role |
| A change at $\tau$ dirties | $\mathrm{owner}(\tau)$, then each later window whose input total changed |

A total that resets daily ignores the previous total in the first hour of
each day. Resetting is the function's decision, not the engine's.

## Overlap

Read intervals may overlap. Bodies never do. One reading can therefore be
read by several windows, but each output row has exactly one owner.

```{figure} _generated/diagrams/window-kinds.svg
:label: fig-window-kinds
:alt: Four readings at 2, 7, 12 and 24 seconds on a timeline from minus 5 to 30 seconds. Pointwise windows sit on each reading. Ten-second buckets tile the axis without overlap. Rolling windows with a ten-second lookback every five seconds overlap, so each reading falls in two of them. The windows that read the reading at 12 seconds are drawn bold: one pointwise window, the bucket from 10 to 20, and the rolling windows anchored at 15 and 20.

Four readings under three window shapes. Bold boxes are the windows that read the reading at 12 s: one pointwise window, one bucket, and two rolling windows.
```

Overlap sets the cost of a change. Correcting the reading at 12 s recomputes
one bucket but two rolling windows.

## Bindings

The input set $I^r(\tau)$ changes when a binding starts or ends. A window that
spans the change reads each stream only where it is bound.

```{figure} _generated/diagrams/window-bindings.svg
:label: fig-window-bindings
:alt: A matrix with input rows probe_1, probe_2 and probe_3 and output rows tank_a.mean and tank_b.mean, from 14:00 to 15:30. Input rows are shaded by the instance they are bound to. probe_1 is bound to tank_a throughout; probe_3 to tank_b throughout; probe_2 to tank_a until 14:32 and to tank_b after. Tank_a's 14:30 bucket reads probe_1 from 14:30 to 15:00 and probe_2 only from 14:30 to 14:32, and owns tank_a.mean from 14:30 to 15:00.

Probe 2 moves from tank A to tank B at 14:32. Tank A's 14:30 bucket reads probe 1 for the whole bucket and probe 2 only until 14:32.
```

The function receives the window's full interval and, for each input, the
part its binding covers. It can refuse to answer when coverage is too low.

A binding change dirties windows like a data change: every window that reads
$\tau$ in the binding's changed span, for both instances.

## Window arithmetic

The engine needs three functions of a window shape, all computed by
arithmetic:

| Function | Result |
| --- | --- |
| $R_r(t)$ | the interval window $t$ reads for role $r$ |
| $\mathrm{readers}_r([a, b))$ | the anchors $t$ whose $R_r(t)$ overlaps $[a, b)$ |
| $\mathrm{owner}(\tau)$ | the anchor whose body contains $\tau$ |

For a Span role, $\mathrm{readers}_r([a, b))$ is every anchor with
$a - A - |B| < t < b + L$, where $|B|$ is the length of the body. For a Latest
role it is $[a,\ b - 1 + m]$. The trigger rows in the tables above are this
formula applied to a single change, $[\tau, \tau + 1)$.

The engine relies on one law: if window $t$'s output can depend on the reading
at $(s, \tau)$, then $t \in \mathrm{readers}_r([\tau, \tau + 1))$.

## The function contract

A function must satisfy this equation for every window $t$:

$$
\text{output on } O \times B(t) = f\big(\text{readings in } I^r \times R_r(t) \text{ for each } r,\ \text{bindings},\ \text{parameters}\big)
$$

So a function:

- receives every reading its window reads, not just the change;
- returns the complete output for its body;
- keeps no state between calls and reads no clock.

In return, the engine guarantees three properties:

- **Order does not matter.** The same readings and plan produce the same
  output, whatever order the readings arrived in.
- **Corrections apply.** A late or corrected reading recomputes every window
  that reads it.
- **Plan changes apply to the past.** A new definition recomputes the whole
  instance. A new binding recomputes the windows in its span.

The engine never looks inside a function, so it cannot update a result
incrementally. It finds the windows a change dirties, recomputes them, and
compares. The [next chapter](execution.md) describes how.
