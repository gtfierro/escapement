"""Captured Acquirium transform used by the sampling benchmark."""

import acquirium as aq
import polars as pl


class Mean(aq.Transform):
    """Publish each stream's current 100 ms bucket mean at the bucket start."""

    inputs = ("x",)
    outputs = {"out": aq.Output()}
    window = aq.FixedBucket("100ms")

    def calculate(self, inputs, context):
        """Fail the run if the engine silently reverts to scalar dispatch."""
        raise AssertionError("expected batched Polars evaluation")

    def calculate_batch(self, inputs, windows, parameters):
        """Keep the bucket identity across instances in the same worker call."""
        means = inputs["x"].group_by("window").agg(pl.col("value").mean())
        return {"out": means.join(windows, on="window").select(
            "window", pl.col("window_start").alias("time"), "value"
        )}
