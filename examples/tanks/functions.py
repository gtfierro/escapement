"""Functions for the tank example. Each is called once per window."""
import polars as pl


def row(ctx, value):
    """One output row at the window's anchor."""
    time = pl.Series([ctx["anchor_ns"]], dtype=pl.Int64).cast(pl.Datetime("ns", "UTC"))
    return pl.DataFrame({"time": time, "value": [float(value)]})


def mean_temperature(frame, ctx):
    return {"mean": row(ctx, frame["value"].mean())}


def high_alarm(frame, ctx):
    return {"alarm": row(ctx, frame["value"].max() > ctx["parameters"]["limit"])}
