"""Helpers for writing Python operator functions.

A function returns one frame per output port with exactly the columns of
``SCHEMA``, in that order. ``emit`` and ``empty`` build those frames for a
per-window function; ``emit_windows`` builds them for a batch function.
"""

from typing import Any, Mapping

import polars as pl

#: Columns and types of every output frame, in order.
#: Each row sets exactly one of ``value`` (a number) and ``text``; a numeric
#: function may leave the ``text`` column out.
SCHEMA = {
    "event_time_ns": pl.Int64,
    "sample_key": pl.Int64,
    "value": pl.Float64,
    "text": pl.String,
    "quality": pl.UInt32,
}


def empty() -> pl.DataFrame:
    """No output for this window; retracts any previous result."""
    return pl.DataFrame(schema=SCHEMA)


def emit(
    context: Mapping[str, Any], value: float | str | None, *, quality: int = 0
) -> pl.DataFrame:
    """One output row at this window's timestamp, a number or text, or
    ``empty()`` when value is None."""
    if value is None:
        return empty()
    text = value if isinstance(value, str) else None
    return pl.DataFrame(
        {
            "event_time_ns": [context["window_ns"]],
            "sample_key": [0],
            "value": [None if text is not None else float(value)],
            "text": [text],
            "quality": [quality],
        },
        schema=SCHEMA,
    )


def emit_windows(frame: pl.DataFrame) -> pl.DataFrame:
    """Batch output: one row per row of ``frame``, from its ``window_ns`` and
    ``value`` columns and optional ``text`` and ``quality`` columns. A row
    with text leaves ``value`` null."""
    quality = pl.col("quality") if "quality" in frame.columns else pl.lit(0)
    text = pl.col("text") if "text" in frame.columns else pl.lit(None, pl.String)
    value = pl.col("value") if "value" in frame.columns else pl.lit(None, pl.Float64)
    return frame.select(
        pl.col("window_ns").alias("event_time_ns"),
        pl.lit(0).alias("sample_key"),
        value.alias("value"),
        text.alias("text"),
        quality.alias("quality"),
    ).cast(SCHEMA)
