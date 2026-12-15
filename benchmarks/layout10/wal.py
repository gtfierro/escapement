"""Observe DuckDB's checkpoint file transitions during a Linux replay.

The bundled DuckDB writes a checkpoint marker, closes the main WAL and
eventually deletes or replaces it. These notifications bracket part of
that work. Kernel delivery and Python scheduling can delay both timestamps.
Keep raw observations so simultaneous notifications remain visible.
"""

from contextlib import contextmanager
import ctypes
import os
from select import select
from struct import Struct
from threading import Event, Thread
from time import monotonic_ns

from inputs import require


HEADER = Struct("iIII")  # Linux inotify_event, followed by a padded name
# IN_CLOSE_WRITE, IN_MOVED_TO and IN_DELETE on the main WAL.
ACTIONS = {0x8: "close", 0x80: "replace", 0x200: "delete"}
OVERFLOW = 0x4000


def notifications(data):
    """Filter directory activity. A dropped event invalidates the timeline."""
    index = 0
    while index < len(data):
        _, mask, _, size = HEADER.unpack_from(data, index)
        require(not mask & OVERFLOW, "WAL notification overflow")
        index += HEADER.size
        name = data[index:index + size].rstrip(b"\0")
        index += size
        if name == b"catalog.duckdb.wal" and mask in ACTIONS:
            yield ACTIONS[mask]


def checkpoint_windows(events):
    """Pair observed WAL closes with deletes or replacements in trace order.

    A close can precede the end of observation without a matching delete.
    Report partial observations separately. Never bridge a repeated close.
    """
    start = None
    unmatched = 0
    windows = []
    for event in events:
        if event["event"] != "wal":
            continue
        when = event["observed_ns"]
        if event["action"] == "close":
            unmatched += start is not None
            start = when
        elif start is None:
            unmatched += 1
        else:
            require(start <= when, "WAL clock moved backwards")
            windows.append((start, when))
            start = None
    return windows, unmatched + (start is not None)


@contextmanager
def watch_wal(store, evidence):
    """Watch only the live trials between recovery and the final flush.

    Drain the queue before closing the descriptor. A normal engine close
    can also unlink the WAL, so keep it outside the observation period.
    """
    libc = ctypes.CDLL(None, use_errno=True)
    fd = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
    if fd < 0:
        raise OSError(ctypes.get_errno(), "inotify_init1")
    try:
        if libc.inotify_add_watch(fd, os.fsencode(store), sum(ACTIONS)) < 0:
            raise OSError(ctypes.get_errno(), "inotify_add_watch")
        stop = Event()

        def observe():
            """Timestamp a batch at receipt, before waiting for the trace writer."""
            try:
                while True:
                    try:
                        data = os.read(fd, 65536)
                    except BlockingIOError:
                        if stop.is_set():
                            break
                        select([fd], [], [], 0.1)
                        continue
                    observed = monotonic_ns() - evidence.origin
                    for action in notifications(data):
                        evidence.log("wal", action=action, observed_ns=observed)
            except Exception as error:
                evidence.abort(error)

        thread = Thread(target=observe, name="wal-events")
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
        evidence.check()
    finally:
        os.close(fd)
