"""Wire together the independent producer, DAG definition and terminal reader."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import math
from pathlib import Path
import tempfile
import threading
import time
import uuid

from escapement import Engine, Processor

from .consumer import display
from .dag import DIRECTORY, build_plan
from .generator import generate


def deploy(engine: Engine, processor: Processor, metadata: str) -> None:
    plan = build_plan(metadata)
    # Reverting to a previously seen graph is a new activation, even though its
    # immutable plan ID is reused. Each deployment occurrence gets its own ID.
    request_id = f"deploy-{uuid.uuid4().hex}"
    receipt = engine.activate(request_id, plan)
    processor.wake()
    processor.read_after(receipt)
    print("[metadata] Resolved room inputs:", flush=True)
    for operator in plan.operators:
        for item in operator.inputs:
            if item.role == "temperature":
                print(f"  {item.stream} -> {operator.id}", flush=True)


def run(database: Path, metadata_file: Path, *, interval: float, ticks: int) -> None:
    print(f"Database: {database}", flush=True)
    print(f"Watching metadata: {metadata_file}", flush=True)
    print("Ten-second buckets update as readings arrive. Press Ctrl-C to stop.", flush=True)

    with Engine(database) as engine:
        processor = engine.start()
        try:
            serve(engine, processor, metadata_file, interval=interval, ticks=ticks)
        except BaseException:
            # Leave accepted work durable for the next run.
            processor.stop(drain=False)
            raise
        processor.stop()  # Finish accepted work before closing.


def serve(engine: Engine, processor: Processor, metadata_file: Path, *, interval: float, ticks: int) -> None:
    metadata = metadata_file.read_text()
    deploy(engine, processor, metadata)
    previous_epoch = -1
    stop = threading.Event()

    # The producer submits independently. Rust processes the DAG in the
    # background. This main thread only watches metadata and reads.
    with ThreadPoolExecutor(max_workers=1) as pool:
        producer = pool.submit(generate, engine, processor, stop, interval=interval, ticks=ticks)
        try:
            while not producer.done():
                # An RDF edit changes selections and repairs retained history.
                # Invalid Turtle/declarations keep the last accepted plan;
                # another edit triggers another deployment attempt.
                updated_metadata = metadata_file.read_text()
                if updated_metadata != metadata:
                    metadata = updated_metadata
                    try:
                        deploy(engine, processor, metadata)
                    except ValueError as error:
                        print(f"[metadata] Keeping the previous plan: {error}", flush=True)
                previous_epoch = display(engine, processor, previous_epoch)
                time.sleep(0.2)
        except KeyboardInterrupt:
            print("\nStopping the generator and finishing accepted work...", flush=True)
        finally:
            stop.set()

        # Observe producer errors, then wait for its final accepted request.
        # The last table includes all work, even for a short run.
        last_receipt = producer.result()
        if last_receipt is not None:
            processor.read_after(last_receipt)
        display(engine, processor, previous_epoch)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", type=Path, help="Keep readings and derived history in this DuckDB file.")
    parser.add_argument("--metadata", type=Path, default=DIRECTORY / "metadata.ttl")
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between generated batches (default: 1).")
    parser.add_argument("--ticks", type=int, default=0, help="Stop after N batches; 0 runs until Ctrl-C.")
    args = parser.parse_args()
    if not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval must be finite and positive")
    if args.ticks < 0:
        parser.error("--ticks must be nonnegative")

    if args.database:
        run(args.database, args.metadata, interval=args.interval, ticks=args.ticks)
    else:
        with tempfile.TemporaryDirectory() as directory:
            run(Path(directory) / "live.duckdb", args.metadata, interval=args.interval, ticks=args.ticks)
