"""Example deterministic functions; all time and metadata come from context."""
import json
import math

import polars as pl
# emit(context, value) returns one row at the window, or an empty frame (a
# retraction) when value is None.
from escapement import emit, empty, previous_value, same_period


def room_mean(frame, context):
    # Average each sensor first, then weight participating sensors equally.
    # Sensors with more samples therefore do not dominate the room's result.
    means = frame.group_by("stream").agg(pl.col("value").mean()).sort("stream")
    value = means["value"].mean() if means.height else None
    return {"mean": emit(context, value)}


def alarm(frame, context):
    # Pointwise input has one room-mean row; no alarm means a typed empty result.
    if frame.height > 1:
        raise ValueError("alarm requires at most one row")
    value = frame["value"][0] if frame.height and frame["value"][0] > 25 else None
    return {"alarm": emit(context, value)}


def building_sum(frame, context):
    # Both upstream room means are staged before this join is allowed to run.
    return {"total": emit(context, frame["value"].sum() if frame.height else None)}


# Sequential functions: each window builds on the previous window's outputs,
# which arrive as context["previous"]. Whatever a function must carry forward
# it writes as an output.


def running_total(frame, context):
    # The previous total plus this window's sum, restarted at each reset_ns
    # boundary when the parameter is set. Like Native.cumulative_sum.
    numbers = frame["value"].drop_nulls()
    if numbers.is_empty():
        return {"total": empty()}
    reset = context["parameters"].get("reset_ns")
    carried = reset is None or same_period(context, reset)
    total = previous_value(context, "total", 0.0) if carried else 0.0
    return {"total": emit(context, total + numbers.sum())}


def ewma(frame, context):
    # An exponentially weighted mean with time constant tau_ns, weighted by
    # the time since the previous reading, so irregular sampling is handled.
    # A correction's effect fades by exp(-elapsed / tau_ns) per step, and a
    # repair stops once it rounds away; a long tau_ns may never round away.
    numbers = frame["value"].drop_nulls()
    if numbers.is_empty():
        return {"smoothed": empty()}
    value = numbers.mean()
    previous = context.get("previous")
    if previous is not None:
        elapsed = context["window_ns"] - previous["window_ns"]
        weight = math.exp(-elapsed / context["parameters"]["tau_ns"])
        value = weight * previous_value(context, "smoothed") + (1 - weight) * value
    return {"smoothed": emit(context, value)}


def line_fit(frame, context):
    # Recursive least squares for y = slope * x + intercept, forgetting old
    # windows by `forgetting` (1 keeps all). The model's covariance is state
    # too, so it is written as text beside the parameters.
    x = frame.filter(pl.col("role") == "x")["value"].drop_nulls()
    y = frame.filter(pl.col("role") == "y")["value"].drop_nulls()
    if x.is_empty() or y.is_empty():
        return {"slope": empty(), "intercept": empty(), "state": empty()}
    forgetting = context["parameters"].get("forgetting", 1.0)
    if context.get("previous") is None:
        theta, p = [0.0, 0.0], [[1e6, 0.0], [0.0, 1e6]]
    else:
        theta = [previous_value(context, "slope"), previous_value(context, "intercept")]
        p = json.loads(previous_value(context, "state"))
    phi = [x.mean(), 1.0]
    p_phi = [p[0][0] * phi[0] + p[0][1] * phi[1], p[1][0] * phi[0] + p[1][1] * phi[1]]
    denominator = forgetting + phi[0] * p_phi[0] + phi[1] * p_phi[1]
    gain = [p_phi[0] / denominator, p_phi[1] / denominator]
    error = y.mean() - (theta[0] * phi[0] + theta[1] * phi[1])
    theta = [theta[0] + gain[0] * error, theta[1] + gain[1] * error]
    p = [[(p[i][j] - gain[i] * p_phi[j]) / forgetting for j in range(2)] for i in range(2)]
    return {
        "slope": emit(context, theta[0]),
        "intercept": emit(context, theta[1]),
        "state": emit(context, json.dumps(p)),
    }


def calibrated(frame, context):
    # Each reading times the latest gain at or before it. The operator reads
    # its "gain" role as of the window (Operator.as_of), so the gain row
    # keeps its own, earlier, event_time_ns.
    readings = frame.filter(pl.col("role") == "reading")["value"].drop_nulls()
    gain = frame.filter(pl.col("role") == "gain")["value"].drop_nulls()
    if readings.is_empty() or gain.is_empty():
        return {"calibrated": empty()}
    return {"calibrated": emit(context, readings.mean() * gain[-1])}
