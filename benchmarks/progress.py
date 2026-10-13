"""Opt-in terminal telemetry using the benchmark's publication timestamps."""
from collections import deque

from .metrics import correlate, distribution

# Epochs publish many rows at once and can outlast the ~1 s print interval, so
# a per-interval rate alternates between bursts and zero. Average over this.
RATE_WINDOW_NS = 5_000_000_000


class Progress:
    def __init__(self, requests, baseline, origin_ns):
        self.requests = requests
        self.baseline = baseline
        self.origin_ns = origin_ns
        self.previous_ns = origin_ns
        self.history = deque([(origin_ns, baseline["source_mutations"])])
        self.phase = "load"

    def __call__(self, status, now_ns, reports, *, force=False):
        elapsed_ns = now_ns - self.previous_ns
        if not force and elapsed_ns < 1_000_000_000:
            return
        stats = status["stats"]
        dropped = stats["reports_dropped"] - self.baseline["reports_dropped"]
        correlate(self.requests, reports, reports_dropped=dropped)
        accepted = [row for row in self.requests if row["sequence"] is not None]
        latencies = [(row["completed_ns"] - row["started_ns"]) / 1e6
                     for row in accepted if row["completed_ns"] is not None]
        p95 = distribution(latencies)["p95"]
        latency = "invalid" if dropped else (f"{p95:.2f}" if p95 is not None else "-")
        mutations = stats["source_mutations"]
        self.history.append((now_ns, mutations))
        while len(self.history) > 2 and now_ns - self.history[1][0] >= RATE_WINDOW_NS:
            self.history.popleft()
        start_ns, start_mutations = self.history[0]
        rate = ((mutations - start_mutations) * 1e9 / (now_ns - start_ns)
                if now_ns > start_ns else 0.0)
        epochs = stats["completed_epochs"] - self.baseline["completed_epochs"]
        last = status["last_report"]
        epoch_ms = f"{last['timings']['total_ms']:.2f}" if epochs and last else "-"
        rejected = sum(row["rejected"] for row in self.requests)
        print(f"[{self.phase} {(now_ns - self.origin_ns) / 1e9:.1f}s] "
              f"accepted={len(accepted)} rejected={rejected} "
              f"pending={status['engine']['pending_requests']} "
              f"applied_rows/s(5s)={rate:.1f} epochs={epochs} "
              f"publication_p95_ms={latency} last_epoch_ms={epoch_ms}", flush=True)
        self.previous_ns = now_ns
