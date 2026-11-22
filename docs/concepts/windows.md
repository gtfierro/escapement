# Windows and groups

A window assigns readings to **groups** by measurement time. Each group
has an output timestamp.

| Window | Input rows | Output timestamp |
| --- | --- | --- |
| `Pointwise` | Rows at one timestamp | That timestamp |
| `FixedBucket` | Rows in `[start, start + width)` | Bucket start |
| `Rolling` | Rows in `[t − lookback, t + lookahead]` | Grid point `t` |

The room mean uses fixed buckets. A reading at 2 s belongs to the bucket
starting at 0 s. A reading at 10 s belongs to the next bucket.

## Rolling windows

Rolling windows can overlap. With a ten-minute lookback, one-minute step,
and no lookahead, a correction at noon affects eleven groups, ending
at 12:00 through 12:10 inclusive.

## Empty and partial windows

A bucket with no inputs produces no work solely because time passed.
Deleting a group's last reading can trigger evaluation with an empty
input so the function can replace the stored result.

### Partial windows

An input's validity can clip its contribution to a group. If a sensor
leaves at 14:32, a 14:30–14:35 bucket includes its readings only up to
14:32. Python functions can inspect both extents in the
[window context](../reference/functions.md#context).

## As-of inputs

An as-of input contributes the rows at its latest timestamp at or before
the group's timestamp, within a declared maximum age and the input's
validity. It keeps its own measurement time. For example, an hourly
calibration can feed minute-by-minute measurements. The measurements
create the groups. As-of inputs require a Python function.
