"""Small TOML workload declarations, with explicit command-line overrides."""
from dataclasses import asdict, dataclass, fields
import math
from pathlib import Path
import tomllib


@dataclass(frozen=True)
class Config:
    shape: str = "fanout"
    backend: str = "native"
    streams: int = 4
    width: int = 8
    depth: int = 4
    batches: int = 100
    warmup_batches: int = 5
    batch_size: int = 4
    rate_hz: float = 20.0  # Batches/second; zero offers load without pacing.
    burst_batches: int = 1
    late_every: int = 0
    late_by_ticks: int = 100
    correction_every: int = 0
    seed: int = 42
    workers: int = 4
    epoch_requests: int = 16
    max_pending_requests: int = 1000
    report_capacity: int = 4096
    interval: float = 0.005
    sample_interval: float = 0.05
    drain_timeout: float = 120.0

    def validate(self):
        if self.shape not in {"ingest", "fanout", "chain"}:
            raise ValueError("shape must be ingest, fanout, or chain")
        if self.backend not in {"native", "python"}:
            raise ValueError("backend must be native or python")
        positive = {"streams", "width", "depth", "batches", "batch_size", "burst_batches",
                    "workers", "epoch_requests", "max_pending_requests", "report_capacity"}
        nonnegative = {"warmup_batches", "late_every", "late_by_ticks", "correction_every", "seed"}
        for name in positive | nonnegative:
            value = getattr(self, name)
            if type(value) is not int or value < (1 if name in positive else 0):
                raise ValueError(f"invalid {name}: {value!r}")
        if self.batch_size > 10_000:
            raise ValueError("batch_size exceeds the wrapper's 10,000-row request bound")
        for name in ("rate_hz", "interval", "sample_interval", "drain_timeout"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                raise ValueError(f"invalid {name}: {value!r}")
            if value < 0 or (name != "rate_hz" and value == 0):
                raise ValueError(f"invalid {name}: {value!r}")
            if name in {"interval", "sample_interval"} and int(value * 1e9) == 0:
                raise ValueError(f"{name} must be at least one nanosecond")
        return self

    def to_dict(self):
        return asdict(self)


def load(path: Path, overrides=()):
    values = tomllib.loads(path.read_text())
    allowed = {field.name for field in fields(Config)}
    for assignment in overrides:
        name, separator, literal = assignment.partition("=")
        if not separator:
            raise ValueError("overrides must have the form name=TOML-value")
        values[name] = tomllib.loads(f"value = {literal}")["value"]
    if unknown := values.keys() - allowed:
        raise ValueError(f"unknown configuration fields: {sorted(unknown)}")
    return Config(**values).validate()
