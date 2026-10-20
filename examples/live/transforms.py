"""Pure Polars calculations. Every invocation returns its complete group result."""
import polars as pl

SCHEMA = {
    "event_time_ns": pl.Int64,
    "sample_key": pl.Int64,
    "value": pl.Float64,
    "quality": pl.UInt32,
}


def result_frame(value, context):
    # Empty output retracts any previous result at this bucket/timestamp.
    if value is None:
        return pl.DataFrame(schema=SCHEMA)
    return pl.DataFrame({
        "event_time_ns": [context["window_ns"]],
        "sample_key": [0],
        "value": [float(value)],
        "quality": [0],
    }, schema=SCHEMA)


def mean_temperature(frame, context):
    # Average observations, including corrections/late arrivals in this bucket.
    value = frame["value"].mean()
    return {"mean": result_frame(value, context)}


def hottest_room(frame, context):
    value = frame["value"].max()
    return {"hottest": result_frame(value, context)}


def high_temperature_alarm(frame, context):
    if frame.height > 1:
        raise ValueError("alarm expects one hottest-room value per timestamp")
    value = None
    if frame.height == 1 and frame["value"][0] > 27:
        value = frame["value"][0]
    return {"alarm": result_frame(value, context)}
