"""Seeded source observations, late history, and explicit value corrections."""
import random

import pyarrow as pa

from .dag import source_stream

BASE_NS = 1_800_000_000_000_000_000
TICK_NS = 1_000_000_000


class Generator:
    def __init__(self, config):
        self.config = config
        self.random = random.Random(config.seed)
        self.ordinal = 0
        self.previous = []
        self.expected = {}

    def batch(self, index):
        config = self.config
        correcting = (config.correction_every > 0 and self.previous
                      and (index + 1) % config.correction_every == 0)
        lag = 0
        if config.late_every > 0 and (index + 1) % config.late_every == 0:
            lag = config.late_by_ticks * TICK_NS
        rows = []
        for offset in range(config.batch_size):
            if correcting:
                old = self.previous[offset % len(self.previous)]
                stream, timestamp = old[0], old[1]
            else:
                stream = source_stream(self.ordinal % config.streams)
                timestamp = BASE_NS + (self.ordinal // config.streams) * TICK_NS - lag
                self.ordinal += 1
            # Integer-valued floats keep the independent oracle exact.
            rows.append((stream, timestamp, float(self.random.randrange(10, 41))))
        table = pa.table({
            "ref_uri": [row[0] for row in rows],
            "ts": pa.array([row[1] for row in rows], type=pa.timestamp("ns", tz="UTC")),
            "value": [row[2] for row in rows],
            "value_kind": ["numeric"] * len(rows),
        })
        return table, rows

    def accept(self, rows):
        # Rejected requests never update the correctness oracle. Last row wins,
        # matching the Acquirium wrapper's duplicate normalization contract.
        self.previous = rows
        for stream, timestamp, value in rows:
            self.expected[(stream, timestamp)] = value
