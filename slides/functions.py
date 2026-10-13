import polars as pl

# Every output frame has exactly these columns.
OUTPUT_SCHEMA = {
    "event_time_ns": pl.Int64,
    "sample_key": pl.Int64,
    "value": pl.Float64,
    "quality": pl.UInt32,
}


def room_mean(frame, context):
    # frame: every reading of this room in this bucket
    if frame.is_empty():
        # no readings left: no row, which retracts an old mean
        return {"mean": pl.DataFrame(schema=OUTPUT_SCHEMA)}
    row = {
        "event_time_ns": [context["group"]],  # the bucket's start
        "sample_key": [0],                    # one row per bucket
        "value": [frame["value"].mean()],
        "quality": [0],                       # app-defined flag
    }
    # "mean" is the output port declared on the operator
    return {"mean": pl.DataFrame(row, schema=OUTPUT_SCHEMA)}


def building_total(frame, context):
    # frame: one row per room mean in this bucket
    if frame.is_empty():
        return {"total": pl.DataFrame(schema=OUTPUT_SCHEMA)}
    row = {
        "event_time_ns": [context["group"]],
        "sample_key": [0],
        "value": [frame["value"].sum()],
        "quality": [0],
    }
    return {"total": pl.DataFrame(row, schema=OUTPUT_SCHEMA)}


def too_hot(frame, context):
    # frame: room R's mean for this bucket, a single row
    if frame.is_empty() or frame["value"][0] <= 24.0:
        # not hot: no row, which retracts an old alarm
        return {"hot": pl.DataFrame(schema=OUTPUT_SCHEMA)}
    row = {
        "event_time_ns": [context["group"]],
        "sample_key": [0],
        "value": [frame["value"][0]],         # report the hot mean
        "quality": [0],
    }
    return {"hot": pl.DataFrame(row, schema=OUTPUT_SCHEMA)}
