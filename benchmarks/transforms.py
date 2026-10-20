"""Python equivalents of the native benchmark functions, with identical ports."""
import polars as pl

SCHEMA = {"event_time_ns": pl.Int64, "sample_key": pl.Int64,
          "value": pl.Float64, "quality": pl.UInt32}


def result(value, context):
    if value is None:
        return {"out": pl.DataFrame(schema=SCHEMA)}
    frame = pl.DataFrame({"event_time_ns": [context["window_ns"]], "sample_key": [0],
                          "value": [float(value)], "quality": [0]}, schema=SCHEMA)
    return {"out": frame}


def threshold(frame, context):
    if frame.height > 1:
        raise ValueError("threshold expects at most one input")
    value = None
    if frame.height == 1 and frame["value"][0] > 25.0:
        value = frame["value"][0]
    return result(value, context)


def total(frame, context):
    value = None if frame.is_empty() else sum(frame["value"].to_list())
    return result(value, context)
