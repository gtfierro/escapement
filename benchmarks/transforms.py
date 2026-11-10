"""Python equivalents of the native benchmark functions, with identical ports."""
from escapement import emit


def threshold(frame, context):
    if frame.height > 1:
        raise ValueError("threshold expects at most one input")
    value = None
    if frame.height == 1 and frame["value"][0] > 25.0:
        value = frame["value"][0]
    return {"out": emit(context, value)}


def total(frame, context):
    value = None if frame.is_empty() else sum(frame["value"].to_list())
    return {"out": emit(context, value)}
