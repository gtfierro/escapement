"""Produce sensor batches independently of the DAG and its metadata selections."""
import math
import threading
import time
import uuid

import pyarrow as pa

from escapement import Receipt
from escapement.acquirium import AcquiriumProcessor

SENSOR_R1 = "urn:demo:stream:r1"
SENSOR_R2 = "urn:demo:stream:r2"
SENSOR_S1 = "urn:demo:stream:s1"


def generate(
    processor: AcquiriumProcessor,
    stop: threading.Event,
    *,
    interval: float,
    ticks: int,
) -> Receipt | None:
    # Distinguish new observations from an earlier run. Each request in this
    # session still has a stable identity if it is retried.
    session = uuid.uuid4().hex
    first_time = time.time_ns()
    tick = 0
    last_receipt = None

    while not stop.is_set() and (ticks == 0 or tick < ticks):
        event_time = time.time_ns()
        if tick == 0:
            first_time = event_time
        room_r_temperature = 25 + 6 * math.sin(tick / 3)
        room_s_temperature = 21 + math.sin(tick / 4)

        # Acquirium's normalized batch shape. The producer publishes by stream
        # ID; only metadata determines which room receives each reading.
        batch = pa.table({
            "ref_uri": [SENSOR_R1, SENSOR_R2, SENSOR_S1],
            "ts": pa.array([event_time, event_time, event_time], type=pa.timestamp("ns", tz="UTC")),
            "value": [round(room_r_temperature, 2), round(room_r_temperature + 1, 2), round(room_s_temperature, 2)],
            "value_kind": ["numeric", "numeric", "numeric"],
        })
        last_receipt = processor.ingest_arrow("live-generator", f"{session}:tick-{tick}", batch)

        # Deliver an older event after newer ones have already arrived. It can
        # create or revise an earlier bucket; the consumer shows recent history.
        if tick == 5:
            late = pa.table({
                "ref_uri": [SENSOR_R1],
                "ts": pa.array([first_time - 12_000_000_000], type=pa.timestamp("ns", tz="UTC")),
                "value": [18.0],
                "value_kind": ["numeric"],
            })
            last_receipt = processor.ingest_arrow("live-generator", f"{session}:late", late)
            print("[generator] Delivered a reading from 12 seconds before startup.", flush=True)

        # Correct an existing observation by reusing its stream/timestamp key.
        if tick == 8:
            correction = pa.table({
                "ref_uri": [SENSOR_R1],
                "ts": pa.array([first_time], type=pa.timestamp("ns", tz="UTC")),
                "value": [15.0],
                "value_kind": ["numeric"],
            })
            last_receipt = processor.ingest_arrow("live-generator", f"{session}:correction", correction)
            print("[generator] Corrected the first r1 observation to 15 degrees.", flush=True)

        tick += 1
        # Interruptible pacing keeps Ctrl-C/shutdown responsive.
        if ticks == 0 or tick < ticks:
            stop.wait(interval)

    return last_receipt
