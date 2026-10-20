"""Helpers for writing Python operator functions.

A function returns one frame per output port with exactly the columns of
``SCHEMA``, in that order. ``emit`` and ``empty`` build those frames for a
per-window function; ``emit_windows`` builds them for a batch function.
"""

from typing import Any, Mapping

import polars as pl

#: Columns and types of every output frame, in order.
SCHEMA = {
    "event_time_ns": pl.Int64,
    "sample_key": pl.Int64,
    "value": pl.Float64,
    "quality": pl.UInt32,
}


def empty() -> pl.DataFrame:
    """No output for this window; retracts any previous result."""
    return pl.DataFrame(schema=SCHEMA)


def emit(context: Mapping[str, Any], value: float | None, *, quality: int = 0) -> pl.DataFrame:
    """One output row at this window's timestamp, or ``empty()`` when value is None."""
    if value is None:
        return empty()
    return pl.DataFrame(
        {
            "event_time_ns": [context["window_ns"]],
            "sample_key": [0],
            "value": [float(value)],
            "quality": [quality],
        },
        schema=SCHEMA,
    )


def emit_windows(frame: pl.DataFrame) -> pl.DataFrame:
    """Batch output: one row per row of ``frame``, from its ``window_ns`` and
    ``value`` columns and an optional ``quality`` column (default 0)."""
    quality = pl.col("quality") if "quality" in frame.columns else pl.lit(0)
    return frame.select(
        pl.col("window_ns").alias("event_time_ns"),
        pl.lit(0).alias("sample_key"),
        pl.col("value"),
        quality.alias("quality"),
    ).cast(SCHEMA)
