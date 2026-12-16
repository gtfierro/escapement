"""Independent replay checks on a tiny synthetic archive and request trace."""

from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from threading import Event
from unittest.mock import Mock, patch
import json
import unittest

import duckdb
import pyarrow as pa

from amplification import measure
from build_growth import intervals
from evidence import Evidence, Requests, check_status, distribution, summarize
from inputs import (ANCHOR, DAY, Digests, archive_bounds, archive_reader, archive_windows,
                    live, rows, source_names, synthetic)
from native_scans import layouts, probe
from profile_ingest import prefix, prepare_prefix, timings
from profile_maintenance import reference
from progress import report, trace
from pruning import diagnose, exposure, reclaim_windows
from qa.legacy_backup import watermark
from reader_profile import APPEND, PUBLISH, overlaps, summarize as reader_profile
from replay import build_history, compare_derived, flush, ingest, maintenance, maintenance_trials, options
from retire_cost import attribute, storage_waits
from retirement_controls import READERS, verify_live, wal_bytes, worker_policy
from retirement_summary import commit_trend, reader_checks, tail_after_cleanup, workspace
from wal import HEADER, checkpoint_windows, notifications


def digest(*batches):
    """Compute a summary using arbitrary input batch boundaries."""
    result = Digests()
    for batch in batches:
        result.add(batch)
    return result.finish()


class Profile(unittest.TestCase):
    def test_commit_attribution_with_overlapping_writers(self):
        """Keep the checkpoint on its owner even when a live commit fits inside it."""
        stages = dict(native_commit=[(0, 110)], log_commit=[(20, 40)],
                      commit=[(120, 135)], derived_commit=[(140, 151)], settlement=[])
        spans = [(1, 2, 1, "wal_lock"), (2, 7, 1, "commit"),
                 (7, 100, 1, "checkpoint"), (8, 11, 1, "sync")]
        for start in (21, 121, 141):
            spans.extend([(start, start+2, 2, "wal_lock"), (start+2, start+3, 2, "wal_write"),
                          (start+3, start+8, 2, "commit"), (start+4, start+7, 2, "sync")])
        owned = attribute(stages, spans)
        self.assertEqual(owned["native_commit", 0]["checkpoint"], 93)
        self.assertEqual(owned["native_commit", 0]["sync"], 0)
        self.assertEqual(owned["log_commit", 0]["sync"], 3)
        with self.assertRaisesRegex(ValueError, "missing log_commit"):
            attribute(stages, [row for row in spans if row[0] != 21])
        stages["log_commit"] = stages["native_commit"]
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            attribute(stages, spans)

    def test_storage_waits_use_distinct_threads(self):
        """A long wait during an insert can overlap an independent checkpoint."""
        stages = dict(append_insert=[(0, 40_000_000)], append_update_state=[],
                      publish_update_state=[], native_delete=[])
        spans = [(0, 25_000_000, 1, "checkpoint"), (1, 30_000_001, 2, "vacuum_lock"),
                 (2, 10_000_002, 1, "checkpoint_lock")]
        waits = storage_waits(stages, spans, 0, 40_000_000)
        self.assertEqual(waits["vacuum_lock"]["long"],
                         [dict(ms=30, statements=["append_insert"], other_checkpoint=True)])
        self.assertFalse(waits["checkpoint_lock"]["long"][0]["other_checkpoint"])

    """Match requests to durable epochs independently of observation order."""

    def test_evaluator_intersections(self):
        """Count only visible waits, including a wait across multiple turns."""
        duration = overlaps([(8, 12), (1, 5)])
        self.assertEqual(duration(2, 10), 5 / 1e6)
        self.assertEqual(duration(5, 8), 0)
        self.assertEqual(duration(6, 1), 0)
        with self.assertRaisesRegex(ValueError, "overlapping"):
            overlaps([(2, 5), (4, 9)])

    def test_reader_statement_timing(self):
        """Clip waits at acceptance and distinguish evaluator and source epochs."""
        samples = [("append", 42, 0, 10), ("log_commit", 42, 10, 20),
                   ("accepted", 42, 20, 22), ("driver_turn_wait", 9, 0, 100),
                   ("derived_publish", 8, 5, 90), ("publish_read_state", 8, 10, 30),
                   ("publish_update_state", 8, 30, 50), ("publish_setup", 9, 100, 110),
                   ("commit", 9, 110, 120)]
        samples.extend((name, 42, i, i + 1) for i, name in enumerate(APPEND))
        samples.extend((name, 9, 100 + i, 101 + i) for i, name in enumerate(PUBLISH))
        events = [dict(event="environment", origin=30),
                  dict(event="profile_clock", offset_ns=0, uncertainty_ns=1),
                  dict(event="offered", phase="before-3", request="k", due_ns=0),
                  dict(event="admitted", phase="before-3", request="k", sequence=42),
                  dict(event="observed", phase="before-3", request="k", epoch=9, source_ms=1),
                  dict(event="drain", phase="before-3", t_ns=150),
                  dict(event="profile", dropped=0, samples=samples), dict(event="reopened")]
        result = reader_profile(events)["before-3"]
        self.assertEqual(result["start_ns"], 30)
        self.assertEqual(result["end_ns"], 180)
        costs = result["mean_ms"]
        self.assertEqual(costs["visible_wait"], 78 / 1e6)
        self.assertEqual(costs["wait_in_derived"], 68 / 1e6)
        self.assertEqual(costs["wait_in_derived_state"], 28 / 1e6)
        self.assertEqual(costs["publish_update_state"], 1 / 1e6)
        samples[-1] = (PUBLISH[-1], 9, 108, 111)
        with self.assertRaisesRegex(ValueError, "outside publish_setup"):
            reader_profile(events)

    def test_mixed_overlap_uses_scheduled_arrivals(self):
        """Exclude arrivals before the first bulk offer and after its last commit."""
        events = [dict(event="profile_clock", offset_ns=10, uncertainty_ns=0),
                  dict(event="profile", dropped=0, samples=[("commit", 8, 10, 30),
                                                            ("commit", 9, 40, 80)])]
        for i, (phase, due, epoch) in enumerate([
            ("mixed", 2, 8), ("bulk", 10, 8), ("mixed", 11, 9), ("mixed", 40, 9)
        ]):
            events.append(dict(event="offered", phase=phase, request=i, due_ns=due))
            events.append(dict(event="observed", phase=phase, request=i, epoch=epoch, source_ms=1))
        events.extend([dict(event="import", rows=12, t_ns=100), dict(event="reopened")])
        mixed = timings(events)["mixed_during_bulk_ms"]
        self.assertEqual(mixed["n"], 1)
        self.assertEqual(mixed["p50"], 79 / 1e6)

    def setUp(self):
        """Two deadlines share a publication 5 ms after the trace origin."""
        self.events = [
            dict(event="profile_clock", offset_ns=1_000_000, uncertainty_ns=10),
            dict(event="offered", phase="mixed", request="a", due_ns=0),
            dict(event="offered", phase="mixed", request="b", due_ns=2_000_000),
            dict(event="observed", phase="mixed", request="b", epoch=9, source_ms=4),
            dict(event="observed", phase="mixed", request="a", epoch=9, source_ms=7),
            dict(event="profile", dropped=0, samples=[("commit", 9, 3_000_000, 4_000_000)]),
            dict(event="reopened"),
        ]

    def test_epoch_counted_once(self):
        """The transaction takes 1 ms and both requests see the same end time."""
        result = timings(self.events)
        self.assertEqual(result["stages_ms"]["commit"]["total"], 1)
        self.assertEqual(result["phases"]["mixed"]["commit_ms"], distribution([3, 5]))
        self.assertEqual(result["phases"]["mixed"]["observer_ms"], distribution([1, 2]))

    def test_checkpoint_notifications(self):
        """Ignore other files and flag partial and coalesced WAL intervals."""
        def entry(mask, name=b"catalog.duckdb.wal"):
            return HEADER.pack(1, mask, 0, len(name) + 1) + name + b"\0"

        data = entry(8, b"other") + entry(8) + entry(128) + entry(8) + entry(512)
        self.assertEqual(list(notifications(data)), ["close", "replace", "close", "delete"])
        with self.assertRaises(ValueError):
            list(notifications(entry(0x4000, b"")))
        events = [dict(event="wal", action=action, observed_ns=t) for t, action in
                  [(1, "delete"), (2, "close"), (3, "close"), (4, "replace"),
                   (5, "close"), (5, "delete"), (6, "close")]]
        self.assertEqual(checkpoint_windows(events), ([(3, 4), (5, 5)], 3))

    def test_overlap_uses_half_open_intervals(self):
        """One long request may touch both spans but counts only once."""
        rows = [(a * 1_000_000, b * 1_000_000, {"latency": b - a}) for a, b in
                [(0, 1), (1, 3), (3, 4), (0, 8), (5, 7)]]
        spans = [(1_000_000, 3_000_000), (4_000_000, 4_000_000), (5_000_000, 6_000_000)]
        self.assertEqual(exposure(rows, 2, spans), dict(inside=2, misses_inside=0, fixed=2,
                         misses_fixed=0, overlapping=3, misses_overlapping=1))
        # A quick write can finish before maintenance starts within its fixed window.
        self.assertEqual(exposure(rows, 4, spans)["fixed"], 4)
        with self.assertRaises(ValueError):
            exposure(rows, 2, [(1, 3), (2, 4)])

    def test_pair_control_by_round(self):
        """Compare maintenance p99 to the corresponding idle median."""
        for event in self.events:
            if "request" in event:
                event["phase"] = "idle-1" if event["request"] == "a" else "prune-1"
        self.events.insert(-1, dict(event="pruned", phase="prune-1", previous=1, actual=2,
                                    start_ns=3_000_000, end_ns=6_000_000))
        result = timings(self.events)
        self.assertEqual(result["commit_p99_over_idle_p50"], {"prune-1": 3 / 5})
        self.assertEqual(result["overlapping_requests"], {"prune-1": 1})
        self.events[-2]["previous"] = 2
        self.assertNotIn("overlapping_requests", timings(self.events))

    def test_prune_diagnostic_uses_due_time_and_native_clock(self):
        """The idle request shares a commit but must not enter the prune group."""
        phases = {"a": "prune-3", "b": "idle-3"}
        for event in self.events:
            if "request" in event:
                event["phase"] = phases[event["request"]]
        for sequence, (request, phase) in enumerate(phases.items(), 1):
            self.events.insert(3, dict(event="admitted", phase=phase, request=request,
                                       sequence=sequence))
        samples = self.events[-2]["samples"]
        samples.extend((stage, key, 0, 100) for key in (1, 2) for stage in ("append", "log_commit"))
        samples.extend((stage, 9, 0, 100) for stage in ("pending", "apply", "publish_setup", "check"))
        # After clock alignment, 1 ms of the 2 ms reclaim step precedes the end.
        samples.extend([("prune_wait", 7, 0, 1_000_000), ("reclaim", 5, 0, 2_000_000)])
        self.events.insert(-1, dict(event="pruned", phase="prune-3", previous=5, actual=7,
                                    start_ns=0, end_ns=2_000_000))
        result = diagnose(self.events)
        self.assertEqual(result["longest_call"]["reclaim"], {"count": 1, "overlap_ms": 1})
        self.assertEqual(result["phases"]["during"]["latency_ms"], distribution([5]))
        self.assertEqual(result["phases"]["during"]["budget_ms"], 6)
        self.assertEqual(result["phases"]["during"]["misses"], 0)
        # A second receipt can become visible during the same driver
        # wait. Charge each only for the part it actually experienced.
        samples.remove(("pending", 9, 0, 100))
        samples.extend([("pending", 9, 2_500_000, 2_600_000),
                        ("driver_turn_wait", 9, 500_000, 2_000_000),
                        ("accepted", 1, 100, 200_000), ("accepted", 2, 100, 1_500_000),
                        ("settlement", 7, 100_000, 200_000)])
        updated = diagnose(self.events)["phases"]
        self.assertEqual(updated["prune-3"]["mean_ms"]["turn_after_visible"], 1.5)
        self.assertEqual(updated["idle-3"]["mean_ms"]["turn_after_visible"], 0.5)
        self.assertEqual(updated["idle-3"]["mean_ms"]["visible_to_pending"], 1.0)
        self.assertEqual(updated["prune-3"]["exposure"]["settlement"]["overlapping"], 1)
        self.assertEqual(
            updated["prune-3"]["exposure"]["settlement_outside_calls"]["overlapping"], 0)
        # The longest synchronous wait can move to a later phase when
        # the background worker hands the maintenance turn back.
        self.events.insert(-1, dict(event="pruned", phase="prune-4", previous=7, actual=8,
                                    start_ns=10_000_000, end_ns=14_000_000))
        result = diagnose(self.events, (0, 1, 0))
        self.assertEqual(result["longest_call"]["phase"], "prune-4")
        self.assertEqual(result["phases"]["native"]["latency_ms"], distribution([3]))
        self.events.pop(-2)
        # Moving the deadline before the call changes the arrival group.
        # The publication still spans the call and now misses its budget.
        for event in self.events:
            if event.get("request") == "a":
                if event["event"] == "offered":
                    event["due_ns"] = -2_000_000
                elif event["event"] == "observed":
                    event["source_ms"] = 7
        result = diagnose(self.events)
        self.assertEqual(result["phases"]["outside"]["misses_overlapping_call"], 1)
        samples.pop(1)
        with self.assertRaisesRegex(ValueError, "missing append"):
            diagnose(self.events)

    def test_bad_trace(self):
        """An incomplete trace or impossible clock alignment must never pass."""
        for index, changes in [(3, dict(epoch=10)), (4, dict(source_ms=1)), (5, dict(dropped=1))]:
            events = self.events.copy()
            events[index] = events[index] | changes
            with self.assertRaises(ValueError):
                timings(events)
        with self.assertRaises(ValueError):
            timings(self.events[:-1])

    def test_retirement_inventory(self):
        """Allow empty stages and keep inter-step waits out of active time."""
        steps = [(0, 1_000_000), (3_000_000, 4_000_000), (4_000_000, 5_000_000)]
        windows = reclaim_windows(steps, (0, 2, 1))
        self.assertNotIn("sealed", windows)
        self.assertEqual(windows["native"], dict(start_ns=0, end_ns=4_000_000, steps=2, active_ms=2))
        self.assertEqual(windows["names"]["start_ns"], 4_000_000)
        with self.assertRaisesRegex(ValueError, "inventory"):
            reclaim_windows(steps, (1, 2, 1))

    def test_receipt_window(self):
        """Both observers on the oldest receipt finish before a slot opens."""
        with Requests(Mock(), Mock(), 1) as requests:
            first, second = [Mock(), Mock()], [Mock(), Mock(), Mock()]
            requests.pending.extend([first, second])
            requests.drain(keep=1)
            for future in first:
                future.result.assert_called_once()
            for future in second:
                future.result.assert_not_called()
        for future in second:
            future.result.assert_called_once()

    def test_shard_barrier(self):
        """Limit outstanding work even when a shard ends mid-window."""
        for sliding in (True, False):
            outstanding = []
            with Requests(Mock(), Mock(), 1) as requests:
                def submit(*args):
                    """Record occupancy immediately after admitting a batch."""
                    requests.pending.append([Mock()])
                    outstanding.append(len(requests.pending))

                requests.submit = submit
                batches = [rows(["stream"], [i], [1.0]) for i in range(17)]
                ingest(requests, [(0, 17, batches)], False, "automatic", 17, sliding)
                self.assertFalse(requests.pending)
                self.assertEqual(outstanding, [*range(1, 17), 16 if sliding else 1])

    def test_fresh_maintenance_keys(self):
        """Never time a replay of receipts that were already in the copy."""
        events = [dict(event="environment", profile="small"),
                  dict(event="expected", kind="source", low=0, high=1, streams={"x": [1]}),
                  dict(event="reopened")]
        self.assertEqual(list(reference(events, True)[2]), [3])
        self.assertEqual(list(reference(events, True, "rotate")[2]), [3, 4, 5, 6])
        with self.assertRaisesRegex(ValueError, "keys already used"):
            reference(events[:-1] + [dict(event="offered", phase="prune-6"), events[-1]],
                      True, "rotate")
        events.insert(-1, dict(event="offered", phase="idle-3"))
        with self.assertRaisesRegex(ValueError, "keys already used"):
            reference(events, True)

    def test_two_phase_controls(self):
        """Omitting settlement must keep the two original payload and receipt ranges."""
        with patch("replay.maintenance"), patch("replay.scheduled") as offer:
            maintenance_trials(Mock(), 1213, [3], 1000, skip_settle=True)
        self.assertEqual([call.args[1:] for call in offer.call_args_list],
                         [("idle-3", 1213, 400000, 1000, 10), ("prune-3", 1213, 404000, 1000, 10)])

    def test_short_idle_recovery(self):
        """Shortening idle must leave every prune offer in the restart check."""
        with patch("replay.maintenance"), patch("replay.scheduled") as offer:
            maintenance_trials(Mock(), 1213, [3], 3, skip_settle=True, idle_count=1)
        self.assertEqual([call.args[1:] for call in offer.call_args_list],
                         [("idle-3", 1213, 400000, 1, 10), ("prune-3", 1213, 404000, 3, 10)])
        idle = digest(live(1213, 400000))
        prune = digest(*(live(1213, 404000 + i) for i in range(3)))
        with patch("retirement_controls.snapshot_digest", side_effect=[idle, prune]) as read:
            verify_live(Mock(), 1213, 3, idle_count=1)
        self.assertEqual([call.args[-2:] for call in read.call_args_list],
                         [(ANCHOR + 400000, ANCHOR + 400001), (ANCHOR + 404000, ANCHOR + 404003)])
        with patch("retirement_controls.snapshot_digest", side_effect=[idle, {}]):
            with self.assertRaisesRegex(ValueError, "recovered live digest mismatch"):
                verify_live(Mock(), 1213, 3, idle_count=1)

    def test_workspace_requires_a_held_generation_across_both_swaps(self):
        """Reject a lease released early even if two native steps succeeded."""
        events = [dict(event="environment", policy="rebuild-held"),
                  dict(event="profile_clock", offset_ns=100),
                  dict(event="initial_space", disk_bytes=8000),
                  dict(event="pinned", t_ns=90, rows=500000),
                  dict(event="workspace", native=300, rss=100),
                  dict(event="workspace", native=500, rss=200),
                  dict(event="profile", samples=[("reclaim", 1, 10, 20), ("reclaim", 1, 30, 60)]),
                  dict(event="held", t_ns=170, status={"retired_files": 178}, parquet_bytes=5000),
                  dict(event="released", t_ns=180, rows=500000),
                  dict(event="after_space", disk_bytes=3000, parquet_bytes=1000)]
        stats = workspace(events, 110, 160)
        self.assertEqual(stats["native_growth_mib"], 200 / 2**20)
        self.assertEqual(stats["parquet_freed_mib"], 4000 / 2**20)
        self.assertEqual(stats["longest_native_ms"], 30 / 1e6)
        events[3]["mode"] = "resume"
        with self.assertRaisesRegex(ValueError, "reader did not span"):
            workspace(events, 110, 160)
        events[-3]["status"]["retired_files"] = 0
        self.assertEqual(workspace(events, 110, 160)["held_files"], 0)
        events[-2]["t_ns"] = 150
        with self.assertRaisesRegex(ValueError, "reader did not span"):
            workspace(events, 110, 160)

    def test_checkpoint_wal_size(self):
        """Observe simultaneous WALs without counting unrelated files or the catalog."""
        with TemporaryDirectory() as root:
            store = Path(root)
            (store / "catalog.duckdb").write_bytes(b"catalog")
            self.assertEqual(wal_bytes(store), 0)
            (store / "catalog.duckdb.wal").write_bytes(b"original")
            (store / "catalog.duckdb.wal.checkpoint").write_bytes(b"new")
            self.assertEqual(wal_bytes(store), 11)
            (store / "catalog.duckdb.wal").unlink()
            self.assertEqual(wal_bytes(store), 3)

    def test_commit_trend_counts_shared_commits_once_per_write(self):
        """A shared commit at the next deadline clears both outstanding writes."""
        arrivals = [(i * 1_000_000, ms) for i, ms in enumerate([2, 1, 1, 1, 1])]
        trend = commit_trend(arrivals, 1_000_000, 4_000_000)
        self.assertEqual(trend["peak_outstanding"], 2)
        self.assertEqual(trend["active_thirds_ms"], [distribution([1])] * 3)
        self.assertEqual(trend["after_ms"], distribution([1]))

    def test_retirement_tail_uses_deadlines(self):
        """Exclude a slow write scheduled before the last physical commit."""
        events = [dict(event="profile_clock", offset_ns=1_000_000),
                  dict(event="profile", samples=[("commit", 7, 0, 10_000_000)])]
        for number, due in enumerate((0, 5_000_000, 6_000_000)):
            events.extend([dict(event="offered", phase="prune-3", request=number, due_ns=due),
                           dict(event="observed", phase="prune-3", request=number,
                                epoch=7, source_ms=12)])
        self.assertEqual(tail_after_cleanup(events, 5_000_000, 5), dict(post_n=2, post_misses=1))

    def test_reader_controls(self):
        """A lease must cap pruning without keeping retired files or an open scan."""
        self.assertEqual({worker_policy(mode) for mode in READERS}, {"baseline"})
        tick = 100_000_000
        before = dict(event="before_release", status=dict(retention=23, retired_files=0),
                      t_ns=2100*tick, wal=123)
        events = [dict(event="environment", policy="lease"), dict(event="profile_clock", offset_ns=0),
                  dict(event="control", mode="lease", epoch=23, rows=42, t_ns=0), before,
                  dict(event="released", rows=42, t_ns=2700*tick),
                  dict(event="after_release", status=dict(retired_files=0), t_ns=2800*tick, wal=22)]
        for phase, start, size in (("idle-3", 1, 1000), ("prune-3", 1050, 1000),
                                   ("before-3", 2150, 500), ("after-3", 2850, 500)):
            for i in range(start, start + size):
                # Exactly 100 ms is on time. The last offer misses each window.
                commit = (i + 1)*tick + int(i == start + size - 1)
                events.extend([dict(event="offered", phase=phase, request=i, due_ns=i*tick),
                               dict(event="observed", phase=phase, request=i, epoch=i, source_ms=110),
                               dict(event="profile", samples=[("commit", i, i*tick, commit)])])
            events.append(dict(event="drain", phase=phase, t_ns=(start + size + 1)*tick))
        events.append(dict(event="reopened", t_ns=3500*tick))
        stats = reader_checks(events, 1700*tick, 105)
        self.assertEqual(stats["before_over_period"], 1)
        self.assertEqual(stats["tail_over_budget"], 0)
        with self.assertRaisesRegex(ValueError, "unmatched tail"):
            reader_checks(events, 1751*tick, 105)
        events[0]["policy"] = "resume"
        events[2].update(event="pinned", mode="resume")
        self.assertEqual(reader_checks(events, 1700*tick, 105), stats)
        before["status"]["retired_files"] = 178
        with self.assertRaisesRegex(ValueError, "physical pin"):
            reader_checks(events, 1700*tick, 105)
        before["status"]["retention"] = 24
        with self.assertRaisesRegex(ValueError, "retention floor"):
            reader_checks(events, 1700*tick, 105)

    def test_rotation_keeps_arrivals_forward(self):
        """Every condition takes each position once with the identical time grid."""
        with patch("replay.maintenance"), patch("replay.scheduled") as offer:
            maintenance_trials(Mock(), 1213, range(4, 7), 1000, rotate=True)
        self.assertEqual([call.args[1] for call in offer.call_args_list], [
            "idle-4", "settle-4", "prune-4", "settle-5", "prune-5", "idle-5",
            "prune-6", "idle-6", "settle-6"])
        self.assertEqual([call.args[3] for call in offer.call_args_list],
                         [base + shift for base in (500000, 600000, 700000)
                          for shift in (0, 2000, 4000)])

    def test_full_maintenance_preconditions(self):
        """Only the known partial flush diagnostic permits an interrupted reference."""
        from inputs import ARCHIVE_ROWS

        events = [dict(event="environment", profile="full"),
                  dict(event="expected", kind="source", low=0, high=1, streams={"x": [ARCHIVE_ROWS]}),
                  dict(event="verified_derived", name="active"),
                  dict(event="verified_derived", name="candidate"),
                  dict(event="flush", phase="derived-seal"),
                  dict(event="aborted", error=f"Refused('{ConcurrentFlush.blocked}')")]
        self.assertEqual(list(reference(events, False)[2]), [3, 4, 5])
        events[-1]["error"] = "Refused('unexpected')"
        with self.assertRaisesRegex(ValueError, "unrelated replay failure"):
            reference(events, False)


class ConcurrentFlush(unittest.TestCase):
    """Live settlement can be pinned while the same call at idle must fail."""

    blocked = "refused: flush reached 3, eligible 4, published 5: evaluator work is outstanding"
    status = dict(published=5, eligible=4, evaluated=2, settled=3, retention=2,
                  generation=1, change_log=2, sealed_files=1, pending=0,
                  fault=None, evaluator_fault=None, upkeep_fault=None)

    def test_partial_cut_retries_on_next_tick(self):
        """The reported cut remains evidence even if the evaluator caught up."""
        from escapement import Refused

        engine, stop = Mock(), Mock()
        engine.flush.side_effect = [Refused(self.blocked), None]
        caught_up = self.status | dict(eligible=5, evaluated=5, settled=5, change_log=0)
        engine.status.side_effect = [self.status, caught_up, caught_up, caught_up]
        stop.is_set.side_effect = [False, False, True]
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "run"
            with closing(Evidence(path)) as out:
                maintenance(engine, out, "settle-0", False, stop)
            events = list(trace(path / "events.jsonl"))
        self.assertEqual([e["event"] for e in events], ["flush_partial", "flush"])
        self.assertEqual([events[0][k] for k in ("reached", "eligible", "published")], [3, 4, 5])
        self.assertEqual(report(events)["flush_results"]["settle-0"], dict(partial=1, complete=1))
        self.assertEqual(engine.flush.call_count, 2)
        self.assertEqual(stop.wait.call_count, 2)
        stop.wait.assert_called_with(1)

    def test_live_flush_still_checks_progress_and_faults(self):
        """An incomplete cut cannot hide a storage fault or an unsettled target."""
        from escapement import Refused

        with patch("replay.footprint", return_value={}):
            for change in (dict(upkeep_fault="ENOSPC"), dict(evaluator_fault="failed"),
                           dict(settled=2)):
                engine = Mock()
                engine.status.return_value = self.status | change
                engine.flush.side_effect = Refused(self.blocked)
                with self.subTest(change=change), self.assertRaises(ValueError):
                    flush(engine, Mock(origin=0), "settle-0", idle=False)

    def test_strict_boundaries(self):
        """Only this precise live refusal is recoverable. Final drain stays strict."""
        from escapement import Refused

        for idle, error in [(True, Refused(self.blocked)), (False, Refused("unsupported")),
                            (False, Refused(self.blocked.replace("reached 3", "reached 5"))),
                            (False, RuntimeError(self.blocked))]:
            engine = Mock()
            engine.flush.side_effect = error
            with self.subTest(error=error), self.assertRaises(type(error)) as raised:
                flush(engine, Mock(), "probe", idle=idle)
            self.assertIs(raised.exception, error)
        engine = Mock()
        engine.status.return_value = self.status
        with patch("replay.footprint", return_value={}), self.assertRaisesRegex(ValueError, "log rows"):
            flush(engine, Mock(origin=0), "reclaim")


class BuildGrowth(unittest.TestCase):
    """Check the offline slowdown diagnostics independently of the live store."""

    def test_interval_counters(self):
        """Moving a previously published suffix cannot count as new throughput."""
        def sample(t, settled, pending, published, remaining):
            """Use one cut per publication and leave a suffix at both ends."""
            stats = dict(cuts=published, swaps=published, settled_rows=settled,
                         settle_ns=published * 500_000_000, swap_hold_ns=published * 250_000_000,
                         swap_wait_ns=0, parquet_rows=2)
            status = dict(upkeep=stats, published=published, change_log=pending,
                          backfilling={"instances_remaining": remaining} if remaining else None)
            return dict(event="sample", t_ns=t * 10**9, status=status)

        events = [dict(event="plan", name="active", t_ns=0),
                  sample(1, 10, 7, 5, 3), sample(3, 30, 1, 7, 2), sample(5, 31, 0, 8, 0),
                  dict(event="derived"), sample(7, 55, 3, 10, 1)]
        row, = intervals(events, seconds=2)
        self.assertEqual(row["changes_per_s"], 7)
        self.assertEqual(row["settled_per_cut"], 10)
        self.assertEqual(row["seconds_per_cut"], 0.5)
        self.assertEqual(row["swap_hold_per_cut_s"], 0.25)
        self.assertEqual(row["parquet_rows"], 0)

    def test_native_scans(self):
        """Build in key order even if output names are reversed. Exercise rollback."""
        plan = {"instances": [dict(template="hourly-outliers", key=i, outputs={"canonical": 6 - i})
                              for i in reversed(range(6))], "bindings": []}
        ids = layouts(plan)
        self.assertEqual(ids["by_output_name"], list(reversed(range(6))))
        self.assertEqual(ids["by_instance"], list(range(6)))
        rows = probe(ids["by_instance"], sizes=(2, 4), batch=2, points=10)
        self.assertEqual(rows[-1]["prior_rows"], 40)
        for row in rows:
            self.assertEqual(row["fresh"]["read"]["rows"], 0)
            self.assertGreater(row["one_existing"]["delete"]["rows"], 0)

    def test_energy_priority(self):
        """The control must keep the input of a downstream reader ahead of other roots."""
        cleaners = [dict(template="interpolated-outliers", key=i, outputs={"canonical": i})
                    for i in range(17)]
        meter = dict(template="kwh-daily", key=0, outputs={"canonical": 17})
        plan = {"instances": cleaners + [meter], "bindings": [dict(template="kwh-daily", stream=16)]}
        for ids in layouts(plan).values():
            self.assertEqual(ids, [16, *range(8, 16), *range(8)])


class History(unittest.TestCase):
    """Check that the second activation, including verification, owns the release."""

    def test_partial_reference(self):
        """Compare the completed plan even if the second digest was interrupted."""
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "events.jsonl"
            args = SimpleNamespace(reference_events=path, expected_derived=None)
            actual = {"meter": [1, "digest"]}
            path.write_text(json.dumps(dict(event="derived", name="active", streams=actual))
                            + '\n{"event":"derived","name":"candidate"')
            out = Mock()
            compare_derived(out, args, "active", actual)
            self.assertEqual(out.log.call_args.args, ("verified_derived",))
            with self.assertRaisesRegex(ValueError, "output mismatch"):
                compare_derived(out, args, "active", {})
            compare_derived(out, args, "candidate", actual)
            self.assertEqual(out.log.call_args.args, ("open",))

    def test_release_only_after_both_builds(self):
        """Failure must leave the import resumable and skip the final seal."""
        args = SimpleNamespace(defer_derived=True)
        requests = Mock()
        engine = requests.engine
        engine.pending_import.side_effect = [(-10, 20), None]
        with patch("replay.rebuild", side_effect=ValueError("digest mismatch")), \
                patch("replay.flush") as flush:
            with self.assertRaisesRegex(ValueError, "digest mismatch"):
                build_history(requests, args, [], None, -10, 20)
            engine.begin_import.assert_called_once_with("derived", -10, 20)
            engine.advance_import.assert_not_called()
            flush.assert_not_called()
        with patch("replay.rebuild") as build, patch("replay.flush") as flush:
            build_history(requests, args, [], None, -10, 20)
            build.assert_called_once_with(requests, args, [], None)
            engine.advance_import.assert_called_once_with("derived", 20)
            flush.assert_called_once_with(engine, requests.evidence, "derived-seal")


class Inputs(unittest.TestCase):
    """Compare generated and exported source data across physical encodings."""

    def test_golden(self):
        """Lock seed, fixture density and both payload representations."""
        batches = [batch for _, _, shard in synthetic(13) for batch in shard]
        self.assertEqual(sum(b.num_rows for b in batches), 5129)
        self.assertEqual(digest(batches[0]), {
            "fixture/dense": [4096, "958b456bc8b7883bb582ff931a3af7e0084b5e483b0dc0d737a8e340c1a22ae6"],
            "fixture/sparse": [3, "5b4120026c7df33edec6fd5155aa212a78c29598adc367505d5c9283ee77a4df"],
        })

    def test_stream_boundaries(self):
        """Dictionary streams, UTC timestamps, offsets and signed zero normalize."""
        batch = rows(["a", "a", "a", "a", "b"], [-1, 0, 1, 2, 4],
                     [-0.0, None, 3.5, None, None], [None, "", None, "☃", "b"])
        actual = pa.record_batch({
            "stream": batch.column("stream").dictionary_encode(),
            "time": batch.column("time").cast(pa.timestamp("ns", "UTC")),
            "number": pa.array([0.0, None, 3.5, None, None]),
            "text": batch.column("text"),
        })
        self.assertEqual(digest(batch), digest(actual[:1], actual[1:3], actual[3:]))
        self.assertNotEqual(digest(rows(["a"], [0], [0])),
                            digest(rows(["a"], [0], [None], [""])))
        self.assertNotEqual(digest(rows(["a", "a"], [0, 1], [None, None], ["ab", "c"])),
                            digest(rows(["a", "a"], [0, 1], [None, None], ["a", "bc"])))

    def test_bad_keys_and_masks(self):
        """A repeated key, invalid payload or nonfinite value invalidates evidence."""
        for bad in [rows(["a"], [0], [None]), rows(["a"], [1], [0.0], ["txt"]),
                    rows(["a"], [1], [float("inf")]), rows(["a", "a"], [2, 1], [1, 2])]:
            with self.assertRaises(ValueError):
                digest(bad)
        batch = rows(["x"], [0], [1])
        with self.assertRaises(ValueError):
            digest(batch, batch)

    def test_archive(self):
        """Read legacy rows in key order, skipping derived rows and refusing edits."""
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "quoted'file.duckdb"
            with duckdb.connect(str(path)) as db:
                db.execute("CREATE TABLE streams(id INTEGER, name VARCHAR, kind VARCHAR)")
                db.execute("INSERT INTO streams VALUES (19, 'source', 'source'), (1, 'old', 'derived')")
                db.execute("CREATE TABLE readings(stream INT, event_time BIGINT, value DOUBLE, text VARCHAR)")
                db.execute("INSERT INTO readings VALUES (19,4,NULL,'hi'),(1,4,9,NULL),(19,-5,1,NULL)")
            before = path.read_bytes()
            with archive_reader(path, Path(tmp) / "spill") as db:
                mapped = source_names(db)
                self.assertEqual(mapped, {19: "source"})
                result = [b for _, _, shard in archive_windows(db, mapped) for b in shard]
                self.assertEqual(digest(*result),
                                 digest(rows(["source"] * 2, [-5, 4], [1, None], [None, "hi"])))
                with self.assertRaises(duckdb.Error):
                    db.execute("DELETE FROM legacy.readings")
            self.assertEqual(path.read_bytes(), before)

    def test_legacy_backup_watermark(self):
        """A readable backup can contain work beyond its published snapshot."""
        with duckdb.connect() as db:
            db.execute("CREATE SCHEMA legacy")
            db.execute("CREATE TABLE legacy.store_state AS SELECT 8 layout, 2 published, 1 retention, 5 applied")
            db.execute("CREATE TABLE legacy.log_state AS SELECT 5 accepted")
            db.execute("CREATE TABLE legacy.log(seq BIGINT, kind VARCHAR)")
            db.execute("INSERT INTO legacy.log VALUES (5, 'write')")
            self.assertTrue(watermark(db)["drained"])
            db.execute("UPDATE legacy.log_state SET accepted=7")
            db.execute("INSERT INTO legacy.log VALUES (7, 'write')")
            with self.assertRaisesRegex(ValueError, "incomplete pending log"):
                watermark(db)
            db.execute("INSERT INTO legacy.log VALUES (6, 'catalog')")
            state = watermark(db)
            self.assertFalse(state["drained"])
            self.assertEqual(state["pending"], [(6, "catalog"), (7, "write")])

    def test_aligned_archive(self):
        """Preserve coverage while aligning only interior boundaries."""
        with duckdb.connect() as db:
            db.execute("CREATE SCHEMA legacy")
            db.execute("CREATE TABLE legacy.readings AS SELECT unnest(?) AS event_time",
                       [[19000 * DAY, 20500 * DAY]])
            for days in (28, 56):
                bounds = archive_bounds(db, days)
                self.assertEqual((bounds[0], bounds[-1]), (19000 * DAY, 20500 * DAY + 1))
                self.assertEqual(sorted(set(bounds)), bounds)
                self.assertGreater(len(bounds), 2)
                self.assertTrue(all((t - 4 * DAY) % (days * DAY) == 0 for t in bounds[1:-1]))

    def test_archive_prefix_keeps_short_batches_and_rejects_partial_files(self):
        """Preserve the input reader's actual cuts when caching a short mixed replay."""
        with TemporaryDirectory() as tmp, patch("profile_ingest.benchmark_lock"), \
                patch("profile_ingest.archive_reader"), patch("profile_ingest.source_names"), \
                patch("profile_ingest.archive_bounds", return_value=[0, 5, 9]), \
                patch("profile_ingest.archive_windows") as windows:
            path = Path(tmp) / "prefix.arrow"
            expected = [rows(["a", "a"], [1, 2], [1, 2]), rows(["b"], [3], [None], [""])]
            windows.side_effect = lambda *_: iter([(0, 5, iter(expected))])
            with self.assertRaisesRegex(ValueError, "too small"):
                prepare_prefix(path, 3)
            self.assertFalse(path.exists())
            prepare_prefix(path, 2)
            with self.assertRaises(FileExistsError):
                prepare_prefix(path, 1)
            low, high, actual = prefix(path, 2)
            self.assertEqual((low, high), (0, 5))
            self.assertEqual(list(actual), expected)
            with self.assertRaisesRegex(ValueError, "insufficient"):
                prefix(path, 3)

    def test_progressive_failure(self):
        """Release earlier complete shards but keep a failing final shard native."""
        released = []
        requests = SimpleNamespace(
            drain=lambda: None, evidence=SimpleNamespace(log=lambda *a, **kw: None),
            engine=SimpleNamespace(advance_import=lambda kind, t: released.append((kind, t))),
        )
        with self.assertRaisesRegex(ValueError, "source row count changed"):
            ingest(requests, [(0, 10, ()), (10, 20, ())], True, "progressive", 20)
        self.assertEqual(released, [("source", 10)])

    def test_settings(self):
        """Use the same inputs with independent width, seal age and memory limits."""
        args = SimpleNamespace(profile="small", policy="hybrid", width_days=28,
                               groups=4, seal_days=0, settlement_rows=None)
        small = options(args)
        self.assertEqual(small["partition_interval"], 28 * 86400)
        self.assertEqual(small["seal_after"], 0)
        self.assertEqual(small["settlement_rows"], 500)
        self.assertNotIn("max_request_bytes", small)
        args.profile = "full"
        args.policy = "native"
        full = options(args)
        self.assertIsNone(full["seal_after"])
        self.assertEqual(full["settlement_rows"], 1_000_000)
        args.settlement_rows = 4_000_000
        larger = options(args)
        self.assertEqual(larger["settlement_rows"], 4_000_000)
        self.assertEqual(larger["change_log_rows"], 1_000_000)
        args.settlement_rows = 0
        with self.assertRaisesRegex(ValueError, "settlement rows"):
            options(args)
        self.assertEqual(full["max_request_rows"], 100001)
        self.assertEqual(full["max_request_bytes"], 64 << 20)


class Measurement(unittest.TestCase):
    """Reject incomplete or inconsistent evidence rather than reporting timing success."""

    def test_amplification(self):
        """Cross-check two group histories and reject incomplete or ambiguous cuts."""
        events = [dict(event="environment", settings=dict(partition_interval=86400))]
        for i in range(3):
            events.append(dict(event="sample", status=dict(generation=i, settled=i + 1),
                               t_ns=i * 1_000_000_000))
            if i:
                events.extend([dict(event="offered", request=str(i), rows=3),
                               dict(event="observed", request=str(i), source_ms=10, epoch=i + 1)])
        files = [
            dict(id=[stream, stream], epoch=[1, q], time=[0, 100], rows=stream * q, size=10 * q)
            for stream in (1, 2) for q in (1, 2, 3)
        ]
        result = measure(events, reversed(files), 0, 2)
        self.assertEqual(result["groups"], 2)
        self.assertEqual(result["added"], 6)
        self.assertEqual(result["file_rows"], 15)
        self.assertEqual(result["file_bytes"], 100)
        self.assertEqual(result["net_file_bytes"], 40)
        self.assertEqual(result["seconds"], 2)
        for bad in (files[:-1], files[1:], files + [files[-1]],
                    files[:-1] + [dict(files[-1], rows=20)]):
            with self.assertRaises(ValueError):
                measure(events, bad, 0, 2)
        with self.assertRaises(ValueError):
            measure(events[:2] + events[3:], files, 0, 2)

    def test_upkeep_output(self):
        """Use the import flush before later corrections and reopened counters."""
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "out"
            with closing(Evidence(path)) as out:
                stats = dict(settled_rows=4, cut_ns=100, settle_ns=900,
                             parquet_rows=12, parquet_bytes=80)
                out.log("flush", phase="import", after=dict(upkeep=stats))
                out.log("flush", phase="corrections", after=dict(upkeep={}))
            result = summarize(path / "events.jsonl")["import_upkeep"]
            self.assertEqual(result["parquet_rows_per_change"], 3)
            self.assertEqual(result["parquet_bytes_per_change"], 20)
            self.assertEqual(result["settled_rows_per_busy_s"], 4_000_000)

    def test_progress(self):
        """Use deadlines to group reordered replies and exclude an incomplete final line."""
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "out"
            with closing(Evidence(path)) as out:
                for i in range(4):
                    out.log("offered", phase="bulk", request=str(i), due_ns=i, rows=100000)
                    if i != 2:
                        out.log("admitted", phase="bulk", request=str(i), sequence=i + 1, admit_ms=1)
                for i in (3, 0):
                    out.log("observed", phase="bulk", request=str(i), source_ms=4 - i)
                out.log("failure", phase="bulk", request="2", at="admit", error="rejected")
            events = path / "events.jsonl"
            with events.open("ab") as stream:
                stream.write(b'{"event":"reopened"')
            partial = report(trace(events))
            self.assertEqual(partial["state"], "incomplete")
            self.assertEqual(len(partial["issues"]), 1)
            bulk = partial["phases"]["bulk"]
            self.assertEqual(bulk["admitted_rows"], 300000)
            self.assertEqual(bulk["source_observed_rows"], 200000)
            self.assertEqual(bulk["full_batch_rows_observed"], 200000)
            self.assertEqual(bulk["missing_source"], 2)
            self.assertEqual(bulk["missing_cursor"], 4)
            self.assertEqual(bulk["source_ms_by_quarter"]["first"]["p50"], 4)
            self.assertEqual(bulk["source_ms_by_quarter"]["last"]["p50"], 1)

    def test_progress_backlog(self):
        """Keep the peak and latest backlog distinct even on an aborted run."""
        events = [
            dict(event="sample", t_ns=i, disk_bytes=5, spill_bytes=0, parquet_bytes=0,
                 rss_bytes=8, status=dict(change_log=n, pending=1, retired_files=0, sealed_files=1))
            for i, n in enumerate([2, 8, 4])
        ]
        events[1]["status"]["upkeep_fault"] = "temporary"
        events += [
            dict(event="pruned", phase="prune", actual=0, t_ns=3),
            dict(event="offered", phase="prune", request="i", due_ns=3, rows=20, t_ns=4),
            dict(event="drain", phase="prune", catch_up_ms=1, t_ns=5),
        ]
        result = report(events + [dict(event="aborted", t_ns=6, error="fault")])
        self.assertEqual(result["prune_results"]["prune"]["last_floor"], 0)
        self.assertEqual(result["phases"]["prune"]["missing_confirmed"], 1)
        self.assertEqual(result["phases"]["prune"]["missing_built"], 1)
        self.assertEqual(result["state"], "aborted")
        self.assertEqual(result["first_sampled_faults"]["upkeep_fault"]["t_ns"], 1)
        self.assertEqual(result["backlog"], [(0, 2), (1, 8), (2, 4)])
        self.assertEqual(result["sampled_peaks"]["change_log"], 8)
        self.assertEqual(result["last_sample"]["change_log"], 4)

    def test_existing_directory(self):
        """Pre-existing stores and reports remain untouched."""
        with TemporaryDirectory() as tmp:
            with self.assertRaises(FileExistsError):
                Evidence(Path(tmp))

    def test_gate(self):
        """Check observable order and background errors independently of the engine."""
        valid = dict(published=5, eligible=4, evaluated=2, settled=3, retention=2,
                     generation=1, change_log=2, sealed_files=1, pending=0,
                     fault=None, evaluator_fault=None, upkeep_fault=None)
        check_status(valid)
        for changes in [dict(eligible=2), dict(settled=5), dict(upkeep_fault="ENOSPC")]:
            with self.assertRaises(ValueError):
                check_status(valid | changes)

    def test_nonblocking_observers(self):
        """A pending build must not prevent source or cursor observations."""
        unblock = Event()
        source = Event()
        cursor = Event()

        def snapshot(*, after, derived, built, timeout):
            """Hold only built waits until the test confirms independent completion."""
            if built:
                self.assertTrue(unblock.wait(timeout))
            elif derived:
                cursor.set()
            return SimpleNamespace(applied=after.sequence, epoch=after.sequence)

        engine = SimpleNamespace(snapshot=snapshot, epochs_of=lambda items: [items[0].sequence])
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            with Requests(engine, out, 5) as requests:
                try:
                    for n in (1, 2):
                        requests.submit(str(n), "ordered", lambda: SimpleNamespace(sequence=n),
                                        verify=lambda snap: source.set(), built=True)
                    self.assertTrue(source.wait(2))
                    self.assertTrue(cursor.wait(2))
                finally:
                    unblock.set()
            stats = summarize(out.root / "events.jsonl")["phases"]["ordered"]
            self.assertEqual(stats["missing_source"], 0)
            self.assertEqual(stats["missing_cursor"], 0)
            self.assertEqual(stats["metrics"]["built_ms"]["n"], 2)

    def test_cancel_queued_observers(self):
        """A later failure must interrupt the oldest wait and skip queued builds."""
        from escapement import Timeout

        first = Event()
        release = Event()
        calls = []
        failure = ValueError("second build failed")

        def snapshot(*, after, derived, built, timeout):
            """Hold the first two workers until the whole schedule is queued."""
            if built:
                calls.append(after.sequence)
                self.assertLessEqual(timeout, 1)
                if after.sequence == 1:
                    first.set()
                    self.assertTrue(out.stopped.wait(5))
                    raise Timeout("interrupted wait")
                self.assertTrue(release.wait(5))
                raise failure
            return SimpleNamespace(applied=after.sequence, epoch=after.sequence)

        engine = SimpleNamespace(snapshot=snapshot, epochs_of=lambda items: [items[0].sequence])
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            with self.assertRaisesRegex(ValueError, "second build failed") as caught:
                with Requests(engine, out, 21600) as requests:
                    try:
                        for n in range(1, 1001):
                            requests.submit(str(n), "live", lambda: SimpleNamespace(sequence=n),
                                            built=True)
                        self.assertTrue(first.wait(2))
                    finally:
                        release.set()
                    requests.drain()
            self.assertIs(caught.exception, failure)
            self.assertEqual(sorted(calls), [1, 2])
            log = out.root / "events.jsonl"
            failed = [e for e in trace(log) if e["event"] == "failure"]
            self.assertEqual([(e["request"], e["at"]) for e in failed], [("2", "built")])
            phase = report(trace(log))["phases"]["live"]
            self.assertEqual(phase["offered"], 1000)
            self.assertEqual(phase["metrics"]["built_ms"]["n"], 0)

    def test_wait_budget(self):
        """Time queued and repeated short waits consume one admission budget."""
        from escapement import Timeout

        calls = []

        def snapshot(*, after, derived, built, timeout):
            """Simulate one elapsed polling interval before the final short wait."""
            calls.append(timeout)
            if len(calls) == 1:
                raise Timeout("poll")
            return after

        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            receipt = SimpleNamespace(sequence=1)
            with Requests(SimpleNamespace(snapshot=snapshot), out, 100) as requests:
                # The deadline is fixed. Even though the configured budget is
                # 100 s, only 1.25 s remains when this observer starts.
                with patch("evidence.monotonic_ns", side_effect=[0, 10**9, 10**9]):
                    result = requests._snapshot(receipt, "built", 1_250_000_000)
                self.assertIs(result, receipt)
                self.assertEqual(calls, [1, 0.25])
                with patch("evidence.monotonic_ns", return_value=2_000_000_000):
                    with self.assertRaisesRegex(Timeout, "expired"):
                        requests._snapshot(receipt, "built", 1_250_000_000)
                self.assertEqual(len(calls), 2)

    def test_producer_cancels_workers(self):
        """Producer failure stops other pools sharing the same evidence stream."""
        from escapement import Timeout

        waiting = Event()

        def snapshot(*, after, derived, built, timeout):
            """Stay in flight until the other producer unwinds."""
            waiting.set()
            self.assertTrue(out.stopped.wait(5))
            raise Timeout("cancelled")

        engine = SimpleNamespace(snapshot=snapshot)
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            with self.assertRaisesRegex(RuntimeError, "producer failed"):
                with Requests(engine, out, 3600) as bulk, Requests(engine, out, 3600):
                    bulk.submit("first", "bulk", lambda: SimpleNamespace(sequence=1))
                    self.assertTrue(waiting.wait(2))
                    raise RuntimeError("producer failed")
            self.assertTrue(out.stopped.is_set())
            self.assertFalse(any(e["event"] == "failure" for e in trace(out.root / "events.jsonl")))

    def test_censor_and_repeats(self):
        """Report a missing observation, and reject duplicate durable sequences."""
        with TemporaryDirectory() as tmp, closing(Evidence(Path(tmp) / "out")) as out:
            out.log("offered", request="id", phase="load")
            out.log("admitted", request="id", phase="load", sequence=1, admit_ms=30)
            with self.assertRaises(ValueError):
                out.log("admitted", request="duplicate", phase="load", sequence=1)
            summary = summarize(out.root / "events.jsonl")
            self.assertEqual(summary["phases"]["load"]["missing_source"], 1)
            self.assertEqual(summary["phases"]["load"]["missing_cursor"], 1)
            self.assertIn("OPEN", summary["commit_gate"])
            self.assertEqual(json.loads(json.dumps(summary)), summary)
            self.assertEqual(distribution(range(1, 101)),
                             {"n": 100, "max": 100, "p50": 50, "p90": 90, "p99": 99})


if __name__ == "__main__":
    unittest.main()
