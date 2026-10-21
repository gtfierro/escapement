"""Produce sensor batches independently of the DAG and its metadata selections."""
import math
import threading
import time
import uuid

from escapement import Engine, Mutation, Processor, Receipt

SENSOR_R1 = "urn:demo:stream:r1"
SENSOR_R2 = "urn:demo:stream:r2"
SENSOR_S1 = "urn:demo:stream:s1"


def generate(
    engine: Engine,
    processor: Processor,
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

        # The producer publishes by stream ID; only metadata determines which
        # room receives each reading.
        batch = [
            Mutation.put(SENSOR_R1, event_time, round(room_r_temperature, 2)),
            Mutation.put(SENSOR_R2, event_time, round(room_r_temperature + 1, 2)),
            Mutation.put(SENSOR_S1, event_time, round(room_s_temperature, 2)),
        ]
        last_receipt = ingest(engine, processor, f"{session}:tick-{tick}", batch)

        # Deliver an older event after newer ones have already arrived. It can
        # create or revise an earlier bucket; the consumer shows recent history.
        if tick == 5:
            late = [Mutation.put(SENSOR_R1, first_time - 12_000_000_000, 18.0)]
            last_receipt = ingest(engine, processor, f"{session}:late", late)
            print("[generator] Delivered a reading from 12 seconds before startup.", flush=True)

        # Correct an existing observation by reusing its stream/timestamp key.
        if tick == 8:
            correction = [Mutation.put(SENSOR_R1, first_time, 15.0)]
            last_receipt = ingest(engine, processor, f"{session}:correction", correction)
            print("[generator] Corrected the first r1 observation to 15 degrees.", flush=True)

        tick += 1
        # Interruptible pacing keeps Ctrl-C/shutdown responsive.
        if ticks == 0 or tick < ticks:
            stop.wait(interval)

    return last_receipt


def ingest(engine: Engine, processor: Processor, request_id: str, mutations) -> Receipt:
    receipt = engine.ingest("live-generator", request_id, mutations)
    processor.wake()  # Start the next epoch now rather than at the next poll.
    return receipt
