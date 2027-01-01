"""Python bindings for the Escapement epoch engine.

`Engine` admits requests and publishes them in epochs; a `Snapshot` reads as
of one epoch. Rows go in and out as Arrow, so PyArrow and Polars objects pass
without copies. Every error is an `EscapementError`.
"""

import json
import os
import sys
from importlib.machinery import PathFinder
from importlib.metadata import version as _version
from pathlib import Path

from ._native import (
    Batches,
    Capacity,
    Closed,
    EscapementError,
    Fault,
    NativeEngine,
    NotFound,
    Receipt,
    Refused,
    Snapshot,
    Timeout,
)

# Maturin translates Cargo prereleases (e.g. -alpha.1) into Python's
# package version (a1). Keep the native module's version for tag checks.
__version__ = _version("escapement-db")

__all__ = [
    "Batches", "Capacity", "Closed", "Engine", "EscapementError", "Fault",
    "NotFound", "Receipt", "Refused", "Snapshot", "Timeout",
]


def _plan_text(plan):
    if isinstance(plan, str):
        return plan
    if not isinstance(plan, dict):
        raise Refused("plan must be a dictionary or JSON text")
    try:
        return json.dumps(plan, allow_nan=False)
    except (ValueError, TypeError) as cause:
        raise Refused(f"plan is not valid JSON: {cause}") from cause


def _capture(name, digest, paths):
    # PathFinder finds a module without importing the parent packages. The
    # isolated workers import parents in the usual way when loading it.
    prefix = ""
    search = paths
    spec = None
    for part in name.split("."):
        prefix = f"{prefix}.{part}" if prefix else part
        spec = PathFinder.find_spec(prefix, search)
        if spec is None or (prefix != name and spec.submodule_search_locations is None):
            raise Refused(f"cannot find Python module {name!r}")
        search = spec.submodule_search_locations
    if not spec or not spec.origin or not spec.origin.endswith(".py"):
        raise Refused(f"module {name!r} must have a Python source file")
    file = Path(spec.origin).absolute()
    try:
        source = file.read_bytes()
    except OSError as cause:
        raise Refused(f"cannot read module {name!r} from {file}: {cause}") from cause
    return (name, digest, str(file), spec.submodule_search_locations is not None, source)


class Engine:
    """The engine, open on one store.

    Writers submit requests (`write`, `activate`, `retry`, `recompute`) and
    get a `Receipt` once the request is durable. A background driver applies
    pending requests in order, a batch to a source epoch, and publishes each
    epoch whole. A background evaluator then brings the derived streams up
    to the source epochs in passes, each published as an epoch of its own:
    live passes move the cursor `evaluated`, and build passes build, beside
    them, what is too large for a live pass. Readers take a `Snapshot` and
    never wait for an epoch.

    Use `Engine.open`, ideally as a context manager: leaving the block closes
    the engine, applying the pending requests unless the block raised.
    """

    def __init__(self, inner, paths):
        self._inner = inner
        self._paths = paths

    @classmethod
    def open(
        cls,
        target,
        *,
        python=None,
        workers=4,
        schema=None,
        module_paths=None,
        epoch_requests=128,
        epoch_rows=1_000_000,
        max_pending=10_000,
        max_request_rows=10_000,
        batch_rows=65_536,
        history_epochs=None,
        memory_limit=None,
        spill_limit=None,
        staging_reserve=None,
        pass_rows=500_000,
        build_workers=None,
        partition_interval=56 * 86400,
        stream_groups=8,
        seal_after=56 * 86400,
        retention=30 * 86400,
        change_log_rows=1_000_000,
        settlement_rows=1_000_000,
        max_request_bytes=4 << 20,
    ):
        """Open the store at `target` and start the epoch driver and the
        evaluator.

        - `target` names a DuckDB directory. Its parent must exist. A new
          directory is created if needed. A `postgres://` URL requires a
          build with PostgreSQL support.
        - `python`: the interpreter that runs functions; the caller's by
          default.
        - `workers`: the Python worker processes that run functions in live
          passes, which bring derived values up to each write.
        - `schema`: the PostgreSQL schema to use, the default one if `None`.
        - `module_paths`: where `activate` looks for function modules;
          `sys.path` by default.
        - `epoch_requests`: the most requests one epoch applies.
        - `epoch_rows`: the most rows and range deletes one epoch applies.
          A write that holds more is applied alone.
        - `max_pending`: the most requests waiting at once. A full inbox
          raises `Capacity`.
        - `max_request_rows`: the most rows and range deletes in one write.
        - `batch_rows`: the most rows in one Arrow batch a read returns.
        - `history_epochs`: keep the last this many published epochs
          readable. As each epoch publishes, the driver prunes the history
          before them, as `prune` would, never past an epoch a live
          snapshot or an unfinished read still needs. `None`
          keeps every epoch until `prune` is called.
        - `memory_limit`: DuckDB only, upper bound on DuckDB's buffer manager
          memory, as a positive byte count (`int`) or size string such as
          `"8GB"` or `"512MiB"`. `None` checks the
          `ESCAPEMENT_DUCKDB_MEMORY_LIMIT` environment variable and otherwise
          leaves DuckDB at its default (80% of host RAM).
        - `spill_limit`: DuckDB temporary spill budget shared by all
          connections. Excludes the catalog, WAL and Parquet files.
          Uses the same size syntax as `memory_limit`. `None` keeps the
          DuckDB default.
        - `staging_reserve`: free space required before and after each
          Parquet write on Linux, macOS and Windows. Uses the same size syntax.
          A write can temporarily cross the threshold. Free space or
          reopen with a smaller reserve to retry. `None` disables the check.
        - `pass_rows`: about how many rows one evaluation pass reads,
          inputs and the stored outputs it compares with together. What a
          pass writes, its differences, is reported but not counted: a
          pass whose functions write about as many rows as they read, as a
          cleaner does, holds about twice this many in all. A live pass
          reads source epochs while their keys come to at most an eighth
          of it. An instance whose work does not fit what is left gets a
          frontier and is built in the background, in build passes of this
          size, while later writes go on being evaluated promptly. Its
          `describe` says `"backfilling"` until it is built.
        - `build_workers`: the Python worker processes that run build
          passes, in a pool of their own; `workers` by default. The pool
          starts on demand. A build evaluates every window of what it
          builds, so it can benefit from more workers than live passes.
          The pools share the machine's cores.
        - `partition_interval` sets the span width in seconds at creation.
          Reopen with the same width. The default is 56 days.
        - `stream_groups` sets the target number of contiguous stream ID
          groups per span, independently for sources and derived readings.
        - `seal_after` sets the delay in seconds after a span ends before it
          can move to Parquet. Use `None` for native storage or zero to
          include the current span on explicit flush.
        - `retention` sets the age in seconds of historical commits to
          keep. The default is 30 days. Use `None` to disable age-based
          pruning. Explicit pruning and `history_epochs` still apply.
        - `change_log_rows` wakes the maintenance worker at this many net
          changes. Smaller batches settle on an idle timer.
        - `settlement_rows` sets the target number of changed rows per
          settlement transaction. A single larger epoch settles whole.
        - `max_request_bytes` limits each encoded request, before compression, to
          4 MiB by default.
        """
        paths = [os.path.abspath(path or ".") for path in (
            sys.path if module_paths is None else module_paths
        )]
        inner = NativeEngine.open(
            os.fspath(target), schema=schema, python=python or sys.executable,
            paths=paths, workers=workers,
            epoch_requests=epoch_requests, epoch_rows=epoch_rows, max_pending=max_pending,
            max_request_rows=max_request_rows, batch_rows=batch_rows,
            history_epochs=history_epochs, memory_limit=memory_limit,
            spill_limit=spill_limit, staging_reserve=staging_reserve,
            pass_rows=pass_rows, build_workers=build_workers,
            partition_interval=partition_interval, stream_groups=stream_groups,
            seal_after=seal_after, retention=retention,
            change_log_rows=change_log_rows, settlement_rows=settlement_rows,
            max_request_bytes=max_request_bytes,
        )
        return cls(inner, paths)

    def write(self, source, request_id, rows=None, *, deletes=None):
        """Admit a write, and return its `Receipt`.

        `rows` is any Arrow table, record batch or stream, such as a PyArrow
        table or a Polars frame, with columns `stream`, `time`, `number` and
        `text`. A row sets at most one of `number` and `text`; with both null
        it deletes its key. `deletes` is a list of `(stream, start, end)`
        range deletes, applied before the rows. A source stream named for the
        first time is created.

        `(source, request_id)` identifies the request. Sending it again with
        the same contents returns the first receipt, and with other contents
        raises `Refused`, for as long as the store keeps the identity: at
        least the 100,000 most recent requests.
        """
        return self._inner.write(source, request_id, rows, deletes=deletes)

    def write_group(self, source, request_id, rows):
        """Admit up to 100,000 Arrow rows as one request and return its receipt.

        The byte limit still applies. The retry identity survives ordinary
        log compaction until the caller acknowledges durable finalization.
        """
        return self._inner.write_group(source, request_id, rows)

    def acknowledge_group(self, source, request_id, receipt):
        """Release a finalized write group's retry identity for normal compaction."""
        return self._inner.acknowledge_group(source, request_id, receipt)

    def activate(self, request_id, plan, *, source="admin", modules=()):
        """Admit an activation of `plan`, and return its `Receipt`.

        `plan` is plan JSON, as a dictionary or text, with `templates`,
        `instances` and `bindings`. Each module a template names is taken
        from `modules` (tuples of name, digest, file name, package flag, and
        Python source bytes) or else found on `module_paths`, checked
        against the template's digest, and its source saved in the store, so
        workers run that source even if the file changes later. The epoch
        that applies the activation publishes the new plan and evaluates
        nothing. The evaluator's next live pass then gives each new or
        redefined instance a frontier at the start of time, and build passes
        build it from there; a rebound instance's rebound windows are
        evaluated in that pass when they fit its budget. Until the pass,
        `describe` reports the changed instances `"activating"`; until they
        are built, `"backfilling"` or `"held"`. `snapshot(after=receipt,
        built=True)` waits for that.

        On DuckDB an output omitted from the new plan ends at activation.
        Earlier snapshots retain their readings. A later plan can reuse
        the name for a fresh output, or a write can claim it as a source.
        Outputs present in both plans keep their readings during rebuild.
        """
        text = _plan_text(plan)
        modules = self._activation_modules(text, modules)
        return self._inner.activate(source, request_id, text, modules)

    def _activation_modules(self, text, supplied):
        by_name = {(item[0], item[1]): item for item in supplied}
        return [
            by_name[(name, digest)] if (name, digest) in by_name else _capture(name, digest, self._paths)
            for name, digest in self._inner.missing_modules(text)
        ]

    def retire(self, request_id, streams, *, source="admin"):
        """Admit a retirement of source streams, and return its `Receipt`.

        `streams` maps each stream name to the ID it had when the caller
        looked, the `id` that `Snapshot.describe` reports. Once applied the
        streams leave the catalog: current reads return no stream and no
        readings for those names, and a later write creates a new, empty
        stream with a new ID. Snapshots of earlier epochs keep the old
        streams and readings until retention passes the retirement; then
        maintenance reclaims their storage. Retirement itself reads and
        rewrites no readings.

        Writes admitted before the retirement apply first. Raises `Refused`,
        and changes nothing, for a derived stream (the message names its
        instance), for a stream the plan binds, and for a name that no
        longer has the ID given, which is how a resent retirement whose
        identity has expired is kept from ending a later stream that reused
        the name. Within the identity window, sending the same request again
        returns its first receipt. PostgreSQL stores refuse retirements.
        """
        return self._inner.retire(source, request_id, dict(streams))

    def retry(self, request_id, instances=None, *, source="admin"):
        """Admit a retry of failed instances, and return its `Receipt`.

        `instances` lists `(template, key)` pairs; `None` retries every
        instance whose function failed. The evaluator's next live pass lifts
        each failure, and build passes continue from the instance's
        frontier.
        """
        return self._inner.retry(request_id, instances, source=source)

    def recompute(self, request_id, instances, ranges=None, *, source="admin"):
        """Admit a recomputation of `instances` over `ranges`, and return its
        `Receipt`.

        `instances` lists `(template, key)` pairs. `ranges` lists half-open
        anchor ranges `(start, end)` in nanoseconds, either end `None` for no
        bound; `None` recomputes all of each instance's history. The ranges
        are merged and cut to each instance's activity bounds. Build passes
        then evaluate every window anchored in them again, whether or not
        its inputs changed, and repair readers where the outputs change.

        Raises `Refused` for an empty list of ranges, a range whose end is
        not after its start, an instance the plan does not have, or a
        request naming only one instance that has failed: retry it, which
        resumes its work. A failed instance named with others is skipped
        and reported. Sent again under the same `request_id`, it is the same
        request. Follow it with `recomputation` or `wait_recomputation`.
        """
        return self._inner.recompute(request_id, instances, ranges, source=source)

    def pause(self, request_id, template, *, source="admin"):
        """Admit a pause of `template`'s instances, and return its `Receipt`.

        Once the epoch that applies it commits, no pass starts evaluating
        the template; passes already evaluating it finish and publish, and
        the pause has then taken full effect (`wait_paused`). Writes go on
        being accepted: the template's frontiers move back over what they
        dirty, its readers are held behind it, and nothing is evaluated
        until `resume`. The pause is stored, so a reopened engine keeps it;
        a plan that removes the template ends it.

        Pausing a paused template changes nothing. Raises `Refused` for a
        template the plan in force after earlier requests does not have,
        and on a store that keeps no pauses (PostgreSQL).
        """
        return self._inner.pause(request_id, template, source=source)

    def resume(self, request_id, template, *, source="admin"):
        """Admit the end of `template`'s pause, and return its `Receipt`
        without waiting for the work it lets go on. Resuming a template
        that is not paused changes nothing; raises `Refused` as `pause`
        does.
        """
        return self._inner.resume(request_id, template, source=source)

    def pauses(self):
        """Each paused template, as of the latest epoch: a dictionary from
        the template to `since`, the epoch that paused it, and `state`,
        `"pausing"` while a pass that was evaluating it when the pause
        applied has yet to publish, then `"paused"`.
        """
        return self._inner.pauses()

    def wait_paused(self, template, timeout=30.0):
        """Wait up to `timeout` seconds until `template`'s pause has taken
        full effect, and return its `pauses` status. Raises `Timeout` when
        it has not, and `NotFound` when the template is not paused: wait
        for the pause's epoch first (`snapshot(after=receipt,
        derived=False)`).
        """
        return self._inner.wait_paused(template, timeout)

    def preview_recompute(self, instances, ranges=None):
        """What `recompute(instances, ranges)` would do now, without
        admitting it or evaluating anything.

        Returns a dictionary with `base`, the epoch it was counted at, and
        `instances`, from each `(template, key)` to a dictionary of:

        - `requested`: the ranges, merged;
        - `effective`: the anchors it would force, cut to the activity
          bounds;
        - `skipped`: why nothing would be forced (the instance has failed,
          or the ranges miss its bounds), or `None`;
        - `reevaluated`, `windows`: anchor ranges of windows built now that
          would be evaluated again, and at most how many;
        - `pending`, `pending_windows`: those already due for evaluation
          (being built, or in another recomputation), evaluated once for
          every request;
        - `input_rows`, `output_rows`: at most how many stored rows those
          windows read, and how many output rows they own;
        - `sequential`: whether it reads its own output, so that evaluation
          continues past the ranges while results change;
        - `downstream`: the instances reading it at any depth, evaluated
          only where an output they read changes;
        - `within_limits`: whether the counts fit one pass's limits;
        - `potential`: the work it may do beyond the ranges (below): for a
          sequential instance, the windows after them, which run only while
          results differ; for one that reads another named instance, the
          windows that read its output where that may change;
        - `earliest`: the first anchor of all of the above, or `None`.

        The result's `downstream` maps each instance that reads a named one,
        at any depth, and may run, to a dictionary of `potential`,
        `sequential`, `earliest`, and `via`, the instances it reads directly
        whose output may change. Its paths are merged: an instance reached
        two ways is counted once.

        A `potential` dictionary holds `anchors`, the anchor ranges of the
        windows that read output that may change, where stored driving
        readings reach; `windows` and `input_rows`, at most how many and
        how many stored rows they read; and `uncertain`, whether an input
        it is driven by may get output where none is stored now, making
        windows no count sees. Whether any of it runs depends on what the
        functions return: a reader whose inputs come back the same does
        not run, and a sequential one may stop early or, with `uncertain`,
        go further. Nothing gives where it stops.

        Raises `Refused` as `recompute` would for the ranges or instances.
        """
        return self._inner.preview_recompute(instances, ranges)

    def recomputation(self, request_id, *, source="admin"):
        """How far the recomputation sent as `request_id` has got, as of the
        latest epoch.

        Returns a dictionary with `source`, `request_id`, `sequence`,
        `applied` (the epoch that applied it, or `None`), `epoch`, `state`
        and `instances`. `state` is `"admitted"`, `"pending"`, `"complete"`
        (every requested window evaluated and published, superseded, or
        skipped) or `"failed"` (only work a failure holds is left: retry
        the failed instance to resume it). Each instance maps to `state`
        (`"pending"`, `"complete"`, `"superseded"`, `"skipped"`, `"failed"`
        or `"paused"`, whose work waits for its template, or one upstream,
        to be resumed), the anchor ranges `requested`, `completed`,
        `remaining` and `superseded`, `reason`, `error` (its own failure),
        `held_by` (failed or paused instances upstream) and `windows`: `evaluated`, how many
        windows were evaluated for the request, counted as they ran and
        fixed once nothing remains, and `remaining`, at most how many are
        left (an estimate from stored extents; `None` when it cannot be
        estimated).

        Raises `NotFound` for a request never sent, or one that finished
        before the retention point passed the epoch that applied it.
        """
        return self._inner.recomputation(request_id, source=source)

    def wait_recomputation(self, request_id, timeout=30.0, *, source="admin"):
        """Wait up to `timeout` seconds for the recomputation sent as
        `request_id` to finish, `"complete"` or `"failed"`, and return its
        `recomputation` status. Raises `Timeout` when it has not; the work
        goes on, and a later call can wait again.
        """
        return self._inner.wait_recomputation(request_id, timeout, source=source)

    def snapshot(self, epoch=None, *, after=None, derived=True, built=False, timeout=30.0):
        """A snapshot of the latest epoch, of epoch `epoch`, or of the first
        epoch whose derived values reflect the request of receipt `after`.

        With `after`, waits up to `timeout` seconds for the evaluator to
        bring the cursor `evaluated` up to the epoch that applied the
        request, and returns the epoch it committed that in: every derived
        stream with no `behind` in `describe` reflects the request there.
        An instance the request sent to building (an activation's new and
        redefined instances, a retried one, one whose work did not fit a
        pass) and the readers held behind it are not there yet; with
        `built=True`, the wait goes on until they are built, failed, or
        held behind a failed instance, and returns the latest epoch then.
        It also waits for builds that earlier requests started and that
        are still in progress, but not for ones later requests start.

        With `derived=False`, returns the epoch that applied the request as
        soon as it is published; its source streams hold the request, and
        its derived streams may not reflect it yet. Raises `Timeout` if the
        wait runs out, and `Closed` if the engine closes first; `built=True`
        raises `Closed` as soon as a close begins, since a close does not
        wait for builds.

        The snapshot holds a retention lease on its epoch until it is
        dropped. An epoch not yet published raises `NotFound`; one before
        the retention point raises `Refused`.
        """
        return self._inner.snapshot(
            epoch, after=after, derived=derived, built=built, timeout=timeout,
        )

    def publish_catalog(self, request_id, catalog, plan=None, *, source="admin", modules=()):
        """Publish durable opaque application catalog bytes, optionally beside a new plan.

        `catalog` is non-empty `bytes`, stored content-addressed by its
        SHA-256 digest and readable from `Snapshot.catalog()`.
        """
        if not isinstance(catalog, (bytes, bytearray)):
            raise Refused("catalog must be bytes")
        text = _plan_text(plan) if plan is not None else None
        modules = [] if text is None else self._activation_modules(text, modules)
        return self._inner.publish_catalog(source, request_id, bytes(catalog), text, modules)

    def preview(self, plan):
        """What activating `plan` now would do, without admitting it.

        Returns a dictionary with `base`, the epoch it was measured against,
        and `instances`, from each `(template, key)` to a dictionary of:

        - `change`: how the activation changes the instance: `"new"`,
          `"redefined"`, `"rebound"`, `"unchanged"` or `"removed"`;
        - `reasons`: for an instance of both plans, every part the
          activation changes (below);
        - `windows`: at most how many windows it makes dirty;
        - `input_rows`: at most how many stored rows those windows read;
        - `output_rows`: how many rows of its stored output they own, which
          is at most what the activation replaces;
        - `calculate`: where those windows are anchored, as anchor ranges;
        - `retract`: where the windows whose stored output the activation
          removes with nothing calculated in their place are anchored:
          those that leave its activity bounds, those no driving reading
          reaches any more (say, where a binding ended), and all of a
          removed instance's;
        - `may_change`: whether it reads, at any depth, an instance whose
          output may change;
        - `affected_by`: the `(template, key)` of each instance it reads
          directly whose output may change, and of each removed instance it
          was bound to. It is empty exactly when `may_change` is false;
        - `within_limits`: whether the counts fit an epoch's limits;
        - `potential`: what it may do beyond `calculate` because output it
          reads may change, as `preview_recompute` describes it: never
          overlapping `calculate`, and merged over every path that reaches
          it. Empty unless `may_change`;
        - `sequential`: whether it reads its own output, so that once a
          window's result changes, evaluation goes on until results stop
          changing;
        - `earliest`: the first anchor of `calculate`, `retract` and the
          potential anchors, or `None`.

        | Reason | What changed |
        |---|---|
        | `function_changed` | The template's function: its module, name or digest |
        | `window_changed` | The template's window |
        | `roles_changed` | The template's roles: one added or removed, or its reach, whether it drives, or what it reads |
        | `parameters_changed` | The instance's parameters |
        | `outputs_changed` | The template's ports, or the streams the instance outputs to |
        | `bindings_changed` | The instance's bindings |
        | `activity_changed` | The instance's `active_from` or `active_until` |

        Any of the first five makes the instance `"redefined"`; otherwise
        either of the last two makes it `"rebound"`. Several can apply at
        once, listed in this order, and a redefined instance lists binding
        and activity changes too. The engine compares what the plans hold:
        a caller that generates its function's module from the rest of the
        template, as Acquirium's wrapper embeds the window, changes
        `function_changed` along with what it embeds, and only the caller
        can tell those apart.

        An anchor range is a half-open `(start, end)` interval of anchor
        time that runs from a run's first anchor to one grid step past its
        last, or one nanosecond past it for instant anchors. Ranges merge
        where they overlap or touch and keep the gaps between them. Every
        output row a window anchored in a range owns lies in that range, so
        for buckets a range is also the time its output covers. `calculate`
        is cut to the activity bounds and to where driving streams have
        readings, by their first and last readings. An instance that reads
        its own output calculates every window from its first dirty one.
        `retract` is cut to where the instance's stored output lies, by its
        first and last rows.

        The ranges describe potential work, as the counts do: a range can
        span gaps in the data. A downstream instance's work is not counted
        and gets no ranges. Whether its output changes depends on what the
        functions return, so only `affected_by` names it. Following those
        links upstream leads to the instances the activation changes
        directly. Nothing is evaluated and nothing is written.
        """
        return self._inner.preview(_plan_text(plan))

    def status(self):
        """What the engine is doing, as a dictionary.

        - `published`: the latest published epoch;
        - `retention`: the earliest epoch that can be read;
        - `accepted`, `applied`: the sequences of the last request accepted
          and the last one a published epoch applied;
        - `evaluated`: the cursor, the epoch whose source readings the
          derived values reflect;
        - `eligible` is the last epoch before the next unevaluated source.
        - `oldest_evaluator_pin` and `evaluator_pins` describe in-flight passes.
        - `settled` is the last epoch incorporated into native or sealed spans.
        - `generation` is the physical layout revision.
        - `layout` is the layout version the open store records, which
          opening checked: 11 for DuckDB, 9 for PostgreSQL.
        - `change_log` counts pending key transitions.
        - `sealed_files` and `retired_files` count active and superseded files.
        - `upkeep` counts work since open. `cuts` consume `settled_rows`
          changes. `cut_ns` measures boundary selection and `settle_ns`
          measures applying those cuts, including swaps. For all committed
          `swaps`, `swap_wait_ns` and `swap_hold_ns` measure cumulative
          time waiting for and holding the exclusive generation gate.
          `max_swap_hold_ns` is the longest hold. `parquet_rows` and
          `parquet_bytes` count published output including replacements.
          `max_group_rows` is the largest such file in rows.
        - `upkeep_fault` holds the last maintenance failure until a retry succeeds.
        - `pending`: requests accepted and not yet applied;
        - `admissions`: admission transactions committed since opening;
        - `fault`: why the epoch driver is paused, or `None`;
        - `evaluator_fault`: why the evaluator is paused, or `None`;
        - `prune_fault`: why the last prune `history_epochs` asked for
          failed, or `None`. Retention stays put and the next epoch retries;
        - `evaluating`: the evaluator's pass in progress, or `None` when
          idle: a dictionary of `kind` (`"live"` or `"build"`), `after` (the
          cursor it started from), `through` (the cursor a live pass
          commits; a build pass's own), `epoch` (the epoch it will commit
          as, unless others publish first), `phase` (`"evaluating"` or
          `"publishing"`), `instances_total`, `instances_done`,
          `windows_done`, `output_rows`, `rows`, what it has read, which
          `pass_rows` bounds, and `differences`, the rows it will write,
          which it does not. While a build pass runs it is the one shown, not the
          live passes beside it;
        - `backfilling`: `{"instances_remaining": N}`, the instances with a
          frontier and no failure of their own, building or held by an input
          that is behind, or `None` when there are none.
        """
        return self._inner.status()

    def epochs(self, after=0, limit=1000):
        """The records of up to `limit` published epochs after epoch `after`.

        Each is a dictionary with `epoch`, `requests` (the first and last
        sequence it applied, or `None`), `activated` (whether it activated a
        plan), `evaluated` (the cursor as of the epoch), and `committed` and
        `report`: when it was committed, in nanoseconds, and what its
        publisher recorded about it. The evaluator's epochs have
        `report["pass"]`, and list in `report["instances"]` the instances
        whose output or record they changed.
        """
        return self._inner.epochs(after, limit)

    def epochs_of(self, receipts):
        """The epoch that applied each receipt's request, `None` for one not
        yet applied."""
        return self._inner.epochs_of(receipts)

    def begin_import(self, kind, start, end):
        """Defer first seals for a DuckDB import over `[start, end)` in UTC ns.

        Call before the first write. Each kind (`"source"` or `"derived"`)
        can have one unfinished import. Settlement and reads continue.
        Existing sealed groups still receive corrections by atomic replacement.
        The deferral survives flush, close and restart. Use `advance_import`
        to release completed ranges.
        """
        return self._inner.begin_import(kind, start, end)

    def advance_import(self, kind, through):
        """Declare every stream of this import complete before `through` (UTC ns).

        Wait for the covering receipts and their evaluation first. Advance
        only over complete input, even when the loader pauses or retries.
        Passing the original exclusive end finishes the import. A span
        overlapping the remaining interval stays native. Call `flush` to
        wait for eligible maintenance.
        """
        return self._inner.advance_import(kind, through)

    def pending_import(self, kind):
        """Return the remaining `(start, end)` in UTC ns, or `None`.

        After interruption, use this to resume the import. This range
        controls first sealing only. Keep the loader's own receipt and
        input checkpoints for replay.
        """
        return self._inner.pending_import(kind)

    def flush(self):
        """Settle published changes and seal eligible spans.

        Wait for write receipts first. If evaluator work blocks the cut,
        this drains the safe prefix and raises `Refused`. Existing readers
        can delay deletion of retired files. An unfinished import keeps
        overlapping spans native even after the log is drained.
        """
        return self._inner.flush()

    def prune(self, before):
        """Delete the versions that ended at or before epoch `before`.

        The retention point moves to `before`, or to an earlier epoch the
        engine still needs: one a stale instance's output reflects, or one a
        live snapshot or unfinished read holds.
        Snapshots before the point raise `Refused`. Returns the new retention
        point. An engine opened with `history_epochs` does this itself.
        """
        return self._inner.prune(before)

    @staticmethod
    def repack(source, destination, *, memory_limit=None):
        """Compact a closed DuckDB store into a new, independent directory.

        Close the engine and release its snapshots and readers first. The
        destination must be absent and outside the source. Repack reads
        the stored partition interval, copies the live database tables
        and referenced Parquet files, then verifies the result before
        publishing it. Allow space for the copy and DuckDB scratch files.
        `memory_limit` has the same meaning as in `Engine.open`.

        The result contains `epoch`, `before` and `after`. Both measurements
        include DuckDB block counts in bytes (`used_bytes`, `reusable_bytes`),
        the catalog length (`catalog_bytes`), active Parquet length
        (`segment_bytes`), total regular file lengths (`file_bytes`) and
        filesystem allocation (`on_disk_bytes`). The totals include stray
        regular files in the store root, staging and segment directories.

        Both directories remain. To switch, open the destination using
        the original partition interval. Repack never prunes history or
        removes the source. A small store may grow.
        """
        return NativeEngine.repack(
            os.fspath(source), os.fspath(destination), memory_limit=memory_limit,
        )

    def backup(self, path):
        """Copy the store into a new DuckDB directory at `path`, and return the
        epoch the copy holds.

        The copy includes the catalog and its immutable Parquet files.
        It preserves all readings, history, plans and pending requests
        at one published epoch. `Engine.open` on the copy resumes at that epoch.
        The driver and the evaluator keep publishing while the copy is made,
        and epochs published meanwhile are not in it. The call blocks until
        the copy is written and closed.

        Raises `Refused` if `path` already exists, and on a PostgreSQL store,
        which supports `pg_dump` on its schema. Choose a destination outside
        the source directory. The final name only appears after verification.
        If syncing the parent directory fails, a complete copy can remain.
        """
        return self._inner.backup(os.fspath(path))

    def close(self, *, drain=True, timeout=None):
        """Stop the epoch driver and the evaluator, and return whether they
        stopped within `timeout` seconds; `None` waits as long as it takes.

        With `drain`, first applies every pending request and brings the
        cursor `evaluated` up to it, so that every derived stream with no
        `behind` reflects it; builds in progress are not waited for, and
        resume at their stored frontiers on the next open. Otherwise stops
        after the epoch being published, gives up the evaluator's passes in
        progress, and pending requests wait for the next open, where the
        passes are computed again. A request submitted concurrently is either admitted before
        the close, and so drained, or raises `Closed`.

        A close that returns `False` leaves the engine stopping: requests
        raise `Closed`, `status` reports the drain's progress, and calling
        `close` again waits on the same stop. `close(drain=False)` then
        gives up the drain after the epoch being published. Once the engine has
        stopped, `close` returns `True` and every other call raises
        `Closed`; snapshots taken before stay readable. A drain that stopped
        at a fault raises `Fault`.
        """
        return self._inner.close(drain=drain, timeout=timeout)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close(drain=exc_type is None)
