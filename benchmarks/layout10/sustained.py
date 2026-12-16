"""Drive the sampling workload through settlement and native retirement.

Use the same expired inventory as fast_retire. Only the private fixture
is seeded offline. Public engine calls advance the floor and remove old
rows. Reopen before checking all input and output keys and survivor hashes.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, ExitStack
import json
from pathlib import Path
from threading import Event
from time import monotonic_ns, sleep

from acquirium.core import Core
from evidence import check_status
from fast_retire import seed
from inputs import require
from replay import flush
from retirement_controls import native
from sampling import Run

OPTIONS = dict(memory_limit="8GB", retention=None, seal_after=None)


class Sustained(Run):
    """Keep a single fixed producer clock across four equal maintenance phases."""

    def run(self, root):
        """Seed one private catalog and verify it again after the server closes."""
        self.root = root
        store = root / "data" / "escapement"
        store.parent.mkdir()
        inventory = seed(store, 100)
        self.stop = Event()
        with ExitStack() as stack:
            self.trace = stack.enter_context(Path(self.args.output).with_suffix(".upkeep.jsonl").open("w"))
            self.setup_driver(stack, root, **OPTIONS)
            stack.callback(self.stop_driver)
            self.install()
            result = self.measure(stack)
            flush(self.core.engine, self, "final")
        with closing(Core(store, workers=2, **OPTIONS)) as reopened:
            self.core = reopened
            status = reopened.engine.status()
            check_status(status)
            require(status["retention"] >= 2 and not status["change_log"]
                    and status["accepted"] == status["applied"] == self.records[-1]["sequence"],
                    f"incomplete recovery {status}")
            self.verify()
        after = native(store)
        require(all(span in after["kept"] for span in inventory["kept"]) and not after["retired"]
                and after["names"] == inventory["names"] + 2000, "wrong surviving inventory")
        return result | dict(reopened=status, seeded=inventory, recovered=after)

    def log(self, event, **fields):
        """Persist progress even if an observer or the final checks fail."""
        row = dict(event=event, at_s=round((monotonic_ns() - self.origin) / 1e9, 3), **fields)
        print(json.dumps(row), file=self.trace, flush=True)

    def observe(self, stage, receipt, rec):
        """Keep the timing probe from holding the floor throughout publication.

        A source snapshot pins the current floor while waiting for the
        write. At 10 Hz that can coincide with every prune. Only acquire
        the source snapshot once the sequence is applied. Derived waits
        already take their lease after the evaluator has caught up.
        """
        if stage == "source":
            deadline = monotonic_ns() + 60_000_000_000
            while self.core.engine.status()["applied"] < receipt.sequence:
                require(monotonic_ns() < deadline, "source publication timed out")
                sleep(0.002)
        super().observe(stage, receipt, rec)

    def blocks(self):
        """Join the maintenance thread before the inherited observer drain."""
        with ThreadPoolExecutor(1) as pool:
            work = pool.submit(self.upkeep)
            try:
                super().blocks()
            finally:
                self.stop.set()
            work.result()

    def upkeep(self):
        """Alternate normal upkeep, explicit flushes, pruning and recovery.

        Prune only previously observed epochs. This keeps delayed receipt
        observers from losing the very history they are attempting to time.
        """
        engine = self.core.engine
        seconds = self.args.seconds
        for tick in range(seconds):
            delay = tick - (monotonic_ns() - self.origin) / 1e9
            if self.stop.wait(max(0, delay)):
                break
            before = engine.status()
            check_status(before)
            self.log("sample", tick=tick, submissions=len(self.records), status=before)
            phase = tick * 4 // seconds
            if phase == 1:
                flush(engine, self, "settle", idle=False)
            elif phase == 2:
                # Both cursor observers consume requests in submission order.
                safe = next((r["epoch"] for r in reversed(self.records)
                             if "derived" in r and "epoch" in r), 0)
                start = monotonic_ns()
                floor = engine.prune(safe)
                self.log("prune", requested=safe, actual=floor,
                         ms=(monotonic_ns() - start) / 1e6, status=engine.status())
