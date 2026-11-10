"""Pure Polars calculations. Every invocation returns its complete group result."""
from escapement import emit


def mean_temperature(frame, context):
    # Average observations, including corrections/late arrivals in this bucket.
    value = frame["value"].mean()
    return {"mean": emit(context, value)}


def hottest_room(frame, context):
    value = frame["value"].max()
    return {"hottest": emit(context, value)}


def high_temperature_alarm(frame, context):
    if frame.height > 1:
        raise ValueError("alarm expects one hottest-room value per timestamp")
    value = None
    if frame.height == 1 and frame["value"][0] > 27:
        value = frame["value"][0]
    return {"alarm": emit(context, value)}
