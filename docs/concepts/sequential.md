# Sequential operators

Some results depend on everything before them. A totalizer's volume at noon
is every flow reading up to noon, and no window short of all of history holds
them. A **sequential** operator evaluates its groups in event-time order and
hands each call the result before it.

## The state is the previous output

A sequential function receives two things: its group's rows, and the latest
earlier group that wrote outputs, with the rows that group read and the
outputs it wrote. That earlier group is the function's **state**.

```text
f(this group's rows, previous group's rows and outputs)  →  this group's outputs
```

A running total adds the group's sum to the previous total. An integral adds
the area from the previous reading to this one. Neither needs anything else.

The engine stores no separate state. The state is the operator's own output
rows, so it is versioned, recovered after a restart, and read as of any epoch
exactly like every other derived row. `explain` shows the previous group a
sequential reading was built on, as `derivation.previous`.

The order is event time, not arrival order. A late reading lands in its
place, and every later result is recomputed as if it had arrived on time.
Logic that must follow arrival order, such as a notification that cannot be
taken back, belongs in a [change-feed consumer](../design/intended-use.md#result-depends-on-order-a-change-feed-consumer)
instead.

## Repairs run forward until results stop changing

The affected groups are found as for any operator
([incremental evaluation](incremental.md#affected-groups)). A sequential
operator then evaluates them one at a time from the earliest, and goes on past
them while the state it hands forward differs from the stored one. It stops at
the first group whose state and outputs equal what is stored.

With a reading of 1 every minute and a running total:

- **A correction at 10:25** changes every total after it, so the repair runs to
  the end of the history.
- **Moving five units from 10:20 to 10:10** changes the totals from 10:10
  through 10:19. The total at 10:20 is evaluated, found equal, and the repair
  stops there.

A repair costs one evaluation per group it reaches, so a running total's
correction costs as many groups as have come since. A correction a month back
replays a month.

## Reset periods bound repairs

A reset restarts the state at every `origin + k·width`. The functions take it
as a `FixedBucket`:

```python
volume_today = Native.integral("volume", per_ns=HOUR, reset=FixedBucket(DAY))
```

A group whose previous group lies before a boundary starts from zero, so a
running total's repair reaches at most the first group after the next
boundary. That group is evaluated, found equal, and the repair stops. An
integral's first step after a boundary starts at the period's last reading, so
correcting that reading also repairs the next period.

An integral counts a step across a boundary in the period it ends in, so no
amount is lost or counted twice: the period totals add up to the integral
without a reset. For a non-negative rate, a daily `max` of the reset integral
is each day's volume. For a lifetime total that stays cheap to correct, keep a
running total of those daily volumes. A correction then repairs the rest of
its day and one total per day since.

## Native sequential functions

| Declaration | Result |
| --- | --- |
| `Native.cumulative_sum(port, reset=None)` | the previous total plus the group's sum |
| `Native.integral(port, per_ns, reset=None, max_gap_ns=None)` | the previous total plus the trapezoid from the previous reading |

`integral` needs `Pointwise()` and at most one number per group, such as one
meter, or meters whose input validities do not overlap. A step longer than
`max_gap_ns` adds nothing, so an offline meter is not integrated across its
outage. A step across a reset boundary counts in the period it ends in. See the [function reference](../reference/functions.md#sequential-functions).

Text readings take no part: a group with only text writes nothing and is not
anyone's state.

## Python sequential functions

`PythonFunction.from_file(path, entrypoint, sequential=True)` makes a Python
function sequential. It is called once per window, in order, and
`context["previous"]` holds the state: the previous window's `window_ns`, the
input `rows` it read, and the `outputs` it wrote by port, each row in the
columns of the input and output frames. `previous` is absent for the first
window.

A function carries forward only what it writes, so it writes its whole state.
A running total writes its total. A recursive estimator writes its parameters
and, on a text port, whatever else its next step needs, such as a covariance
as JSON:

```python
from escapement import emit, empty, previous_value, same_period

def running_total(frame, context):
    numbers = frame["value"].drop_nulls()
    if numbers.is_empty():
        return {"total": empty()}
    reset = context["parameters"].get("reset_ns")
    carried = reset is None or same_period(context, reset)
    total = previous_value(context, "total", 0.0) if carried else 0.0
    return {"total": emit(context, total + numbers.sum())}
```

`previous_value(context, port, default)` reads the number or text a port
wrote, `previous_outputs` and `previous_rows` return the previous window's
outputs and inputs as frames, and `same_period(context, width_ns, origin_ns)`
tells a function whether a reset boundary lies between the previous window
and this one. A Python function resets itself; the engine's repair stops at
the first unchanged window either way.

The engine hands a sequential Python function its windows in **runs**, in one
worker call each: the windows a repair reaches if results keep changing, with
the starting state, each window's stored outputs, and which windows' inputs
changed. The worker calls the function once per window, passing each the
previous result, and stops where the engine would, at the first window that
hands on unchanged state. A run starts at 16 windows and doubles each time
the worker uses it whole, up to 4,096, so a repair that stops after a few
windows sends few and a rebuild sends many. The function itself is unchanged.

`python/transforms.py` has three examples: `running_total` above, `ewma`, an
exponentially weighted mean over irregular samples, and `line_fit`, a
recursive least-squares fit of `y = slope·x + intercept` with a forgetting
factor.

### State that fades

A filter or estimator forgets a correction gradually, and its repair goes on
until the difference rounds away entirely. Whether it ever does depends on how
fast it fades. An EWMA keeps a fraction `w` of the previous value each step;
in a test over 3,000 readings, a correction near the start repaired 80 windows
with `w = 0.61` and every later window with `w = 0.95`. Rounding the output
does not help: a difference up to `u / (2(1 − w))` survives rounding to a unit
`u`, since each step shrinks it by less than half a unit. To bound such a
repair, reset the state each period, or compute the filter over a rolling
window of a few time constants, which is not sequential and repairs only that
window.

## Limits

- **No rolling windows.** Rolling groups overlap, so none comes before
  another. Pointwise and fixed windows only.
- **One group at a time.** An operator's groups are evaluated in order, not in
  parallel. Different operators still run in parallel.
- **Groups per epoch.** `max_groups_per_operator` counts every group a repair
  reaches. A correction further back than that fails the epoch and pauses the
  processor, unless a reset bounds it.
- **Previews count the most a repair can reach.** `preview` reports every
  group from the earliest affected one to the end, since it cannot know where
  results will stop changing without running the function.
- **Python windows cost the function's own calls.** With windows run in
  batches, a window costs little more than the function: about 0.2 ms for the
  example `ewma`, most of it Polars building one-row frames, so a rebuild over
  3,000 readings takes about half a second. `batch=True` does not apply: the
  function is still called once per window.

Next: [plans and scheduling](plans.md) put operators in order.
