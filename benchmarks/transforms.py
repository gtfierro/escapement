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


def fit_constant(frame, context):
    """Fit a scalar by repeated gradient steps over one history window."""
    values = frame["value"].to_list()
    estimate = 0.0
    if values:
        for _ in range(context["parameters"]["passes"]):
            gradient = 0.0
            for value in values:
                gradient += estimate - value
            estimate -= gradient / (8 * len(values))
    return {"out": emit(context, estimate if values else None)}


def score_windows(frame, context):
    import polars as pl
    from escapement import emit_windows

    features = frame.filter(pl.col("role") == "feature").select(
        "window_ns", pl.col("value").alias("feature"),
    )
    models = frame.filter(pl.col("role") == "model").select(
        "window_ns", pl.col("value").alias("model"),
    )
    return {"out": emit_windows(features.join(models, on="window_ns").select(
        "window_ns", (pl.col("feature") + pl.col("model")).alias("value"),
    ))}
