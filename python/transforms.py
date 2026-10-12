"""Example deterministic functions; all time and metadata come from context."""
import polars as pl

SCHEMA = {"event_time_ns": pl.Int64, "sample_key": pl.Int64, "value": pl.Float64, "quality": pl.UInt32}


def emit(value, context):
    # An empty frame is an explicit complete result: retract any previous row.
    # Keep its schema even when empty so the Arrow boundary remains unambiguous.
    if value is None:
        return pl.DataFrame(schema=SCHEMA)
    return pl.DataFrame({"event_time_ns": [context["group"]], "sample_key": [0],
                         "value": [float(value)], "quality": [0]}, schema=SCHEMA)


def room_mean(frame, context):
    # Average each sensor first, then weight participating sensors equally.
    # Sensors with more samples therefore do not dominate the room's result.
    means = frame.group_by("stream").agg(pl.col("value").mean()).sort("stream")
    value = means["value"].mean() if means.height else None
    return {"mean": emit(value, context)}


def alarm(frame, context):
    # Pointwise input has one room-mean row; no alarm means a typed empty result.
    if frame.height > 1:
        raise ValueError("alarm requires at most one row")
    value = frame["value"][0] if frame.height and frame["value"][0] > 25 else None
    return {"alarm": emit(value, context)}


def building_sum(frame, context):
    # Both upstream room means are staged before this join is allowed to run.
    return {"total": emit(frame["value"].sum() if frame.height else None, context)}
