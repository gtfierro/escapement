"""Seeded source observations, late history, and explicit value corrections."""
import random

from escapement import Mutation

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
        # A request may not repeat a key, so the last row for a key wins.
        latest = {(stream, timestamp): value for stream, timestamp, value in rows}
        mutations = [Mutation.put(*key, value) for key, value in sorted(latest.items())]
        return mutations, rows

    def accept(self, rows):
        # Rejected requests never update the correctness oracle. Last row wins,
        # as in batch().
        self.previous = rows
        for stream, timestamp, value in rows:
            self.expected[(stream, timestamp)] = value
