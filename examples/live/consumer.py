"""Poll committed snapshots and display the latest derived history."""
from datetime import datetime, timezone

from escapement.acquirium import AcquiriumProcessor

from .dag import HIGH_TEMPERATURE_ALARM, HOTTEST_ROOM, ROOM_R_MEAN, ROOM_S_MEAN


def temperature(value):
    if value is None:
        return "--"
    return f"{value:.2f}"


def display(processor: AcquiriumProcessor, previous_epoch: int) -> int:
    status = processor.status()
    if status["error"] is not None:
        raise RuntimeError(f"Processing paused: {status['error']}")

    # All values in this display come from one pinned, committed epoch.
    snapshot = processor.snapshot()
    if snapshot.epoch == previous_epoch:
        return previous_epoch
    recent = snapshot.query(HOTTEST_ROOM, limit=3, descending=True)
    lines = [
        "",
        f"Epoch {snapshot.epoch} | pending requests: {status['engine']['pending_requests']}",
        "UTC bucket     Room R    Room S   Hottest   Alarm (>27 C)",
    ]
    for row in reversed(recent):
        bucket = row.event_time_ns
        time_label = datetime.fromtimestamp(bucket // 1_000_000_000, timezone.utc).strftime("%H:%M:%S")
        room_r = temperature(snapshot.value(ROOM_R_MEAN, bucket))
        room_s = temperature(snapshot.value(ROOM_S_MEAN, bucket))
        hottest = temperature(row.value)
        alarm = snapshot.value(HIGH_TEMPERATURE_ALARM, bucket)
        alarm_label = "clear" if alarm is None else "ACTIVE"
        lines.append(f"{time_label:12} {room_r:>7}   {room_s:>7}   {hottest:>7}   {alarm_label}")
    if not recent:
        lines.append("Waiting for sensor readings...")
    # One print keeps the table together while the generator logs deliveries.
    print("\n".join(lines), flush=True)
    return snapshot.epoch
