"""Example deterministic functions; all time and metadata come from context."""
import polars as pl
# emit(context, value) returns one row at the window, or an empty frame (a
# retraction) when value is None.
from escapement import emit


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
