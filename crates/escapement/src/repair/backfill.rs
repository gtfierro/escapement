//! Out-of-core chunked backfill for large plan activations.
//!
//! When an activation introduces or redefines synchronous non-own-ports
//! instances whose combined input history exceeds `Settings::backfill_budget_rows`,
//! the activation epoch records a frontier at the earliest time
//! (`UNBOUNDED_START`), and no error, on those instances instead of computing
//! all history in memory at once. Subsequent backfill epochs walk ready
//! instances up to the row budget — evaluating small streams whole and
//! time-slicing giant streams forward from the frontier, the slice's
//! `cursor` — committing each chunk directly to storage so memory stays
//! bounded and progress survives restarts.
//!
//! A record with a frontier is what layout 8 stored as a `backfilling` error
//! with that cursor; the earliest time stands for its `None`, a backfill no
//! slice has run for.

use crate::geometry::{Interval, Time, UNBOUNDED_START};
use crate::plan::{Active, Class, Comparison, Freshness, InstanceId, Plan, Reads};
use crate::repair::instance::{Shared, SliceOutcome, Visited, Work};
use crate::repair::{Built, InstanceReport, Part, Report, Result, Status, building};
use crate::series::view;
use crate::series::{
    Changes, Extent, Record, RecordChanges, RecordError, Records, Store, StreamId,
};
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};

/// Maximum ready instances inspected per backfill step so extent lookups stay
/// fast even when tens of thousands of instances are waiting to backfill.
const MAX_STEP_CANDIDATES: usize = 128;

/// Threshold above which `view::extent` queries all streams instead of
/// formatting a large `IN (...)` predicate.
const ALL_STREAMS_EXTENT_THRESHOLD: usize = 256;

fn pool(threads: usize) -> Result<Arc<ThreadPool>> {
    static POOLS: OnceLock<Mutex<BTreeMap<usize, Arc<ThreadPool>>>> = OnceLock::new();
    let threads = threads.max(1);
    let mut pools = POOLS
        .get_or_init(Mutex::default)
        .lock()
        .expect("the backfill pools' lock");
    if let Some(pool) = pools.get(&threads) {
        return Ok(pool.clone());
    }
    let pool = ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|i| format!("escapement-backfill-{i}"))
        .build()
        .map_err(|e| {
            crate::repair::Error::Invalid(format!("could not start backfill threads: {e}"))
        })?;
    let pool = Arc::new(pool);
    pools.insert(threads, pool.clone());
    Ok(pool)
}

fn has_own_ports(plan: &Plan, id: &InstanceId) -> bool {
    plan.templates[&id.template]
        .roles
        .values()
        .any(|r| matches!(r.reads, Reads::OwnPorts(_)))
}

fn is_synchronous(plan: &Plan, id: &InstanceId) -> bool {
    plan.templates[&id.template].freshness == Freshness::Synchronous
}

/// Counts synchronous instances in `plan` that are currently backfilling or
/// waiting to be unblocked once a backfilling ancestor finishes.
///
/// Instances that failed (`RecordError::Failed` / `Rejected`) or are held by a
/// failed upstream are excluded so the driver stops once all healthy backfill
/// work has finished.
pub(crate) fn remaining(plan: &Active, records: &Records) -> u64 {
    if records.is_empty() {
        return 0;
    }
    let Ok(dag) = plan.dag() else {
        return 0;
    };
    let mut has_failed_ancestor: BTreeMap<&InstanceId, bool> = BTreeMap::new();
    let mut has_backfilling_ancestor: BTreeMap<&InstanceId, bool> = BTreeMap::new();
    let mut count = 0u64;
    for id in dag.order() {
        if !is_synchronous(plan, id) {
            continue;
        }
        let mut failed_up = false;
        let mut backfill_up = false;
        for src in dag.sources(id) {
            if !is_synchronous(plan, src) {
                continue;
            }
            if *has_failed_ancestor.get(src).unwrap_or(&false) {
                failed_up = true;
            }
            if *has_backfilling_ancestor.get(src).unwrap_or(&false) {
                backfill_up = true;
            }
        }
        let rec = records.get(id);
        let self_failed = matches!(
            rec.and_then(|r| r.error.as_ref()),
            Some(RecordError::Failed { .. } | RecordError::Rejected { .. })
        );
        let self_backfilling = rec.is_some_and(|r| r.frontier.is_some());
        let self_held = rec.is_some_and(Record::only_behind);
        has_failed_ancestor.insert(id, failed_up || self_failed);
        has_backfilling_ancestor.insert(id, backfill_up || self_backfilling);
        if !failed_up && (self_backfilling || self_held) {
            count += 1;
        }
    }
    count
}

/// Decides which newly added or redefined synchronous non-own-ports instances
/// on an activation should be deferred into chunked `Backfilling` epochs.
///
/// Returns an empty set when `budget == usize::MAX` or when total estimated
/// input rows across those instances fit within `budget` (so small activations
/// remain inline single-epoch publications).
#[allow(clippy::too_many_arguments)]
pub(crate) fn should_defer(
    store: &dyn Store,
    plan: &Plan,
    comparison: &Comparison,
    records: &Records,
    ids: &BTreeMap<String, StreamId>,
    changes: &Changes,
    budget: usize,
) -> Result<BTreeSet<InstanceId>> {
    if budget == usize::MAX {
        return Ok(BTreeSet::new());
    }
    let mut candidates: Vec<&InstanceId> = Vec::new();
    for id in plan.instances.keys() {
        if !is_synchronous(plan, id) || has_own_ports(plan, id) {
            continue;
        }
        let whole_work = matches!(
            comparison.instances.get(id),
            Some(Class::New | Class::Redefined)
        );
        let redefined_backfill = records.get(id).is_some_and(|r| r.frontier.is_some())
            && records[id].definition != plan.digest(id).unwrap_or_default();
        if whole_work || redefined_backfill {
            candidates.push(id);
        }
    }
    if candidates.is_empty() {
        return Ok(BTreeSet::new());
    }

    let mut driving: BTreeSet<StreamId> = BTreeSet::new();
    for id in &candidates {
        let template = &plan.templates[&id.template];
        for b in plan.bindings_of(id) {
            if template.roles[&b.role].driving
                && let Some(&sid) = ids.get(&b.stream)
            {
                driving.insert(sid);
            }
        }
    }
    if driving.is_empty() {
        return Ok(BTreeSet::new());
    }

    let view = building(changes);
    let extents = if driving.len() > ALL_STREAMS_EXTENT_THRESHOLD {
        view::extent(store, &view, None, Interval::ALL)?
    } else {
        let list: Vec<StreamId> = driving.iter().copied().collect();
        view::extent(store, &view, Some(&list), Interval::ALL)?
    };
    let counts: BTreeMap<StreamId, u64> =
        extents.into_iter().map(|e| (e.stream, e.count)).collect();

    let mut total_rows = 0u64;
    for id in &candidates {
        let template = &plan.templates[&id.template];
        for b in plan.bindings_of(id) {
            if template.roles[&b.role].driving
                && let Some(&sid) = ids.get(&b.stream)
            {
                total_rows = total_rows.saturating_add(counts.get(&sid).copied().unwrap_or(0));
            }
        }
    }
    if total_rows <= budget as u64 {
        return Ok(BTreeSet::new());
    }
    Ok(candidates.into_iter().cloned().collect())
}

/// Runs one bounded backfill step on top of `shared.base`, advancing ready
/// `Backfilling` (and newly unblocked `Held`) instances up to
/// `shared.settings.backfill_budget_rows`.
pub(crate) fn step(shared: &Shared, base_changes: Changes) -> Result<Built> {
    let budget = shared.settings.backfill_budget_rows.max(1);
    let plan = shared.plan;
    let records = shared.records;

    // Collect ready instances in DAG order: `Backfilling` or `Held` (error: None)
    // synchronous instances whose synchronous upstreams have no records.
    let mut ready: Vec<InstanceId> = Vec::new();
    for id in shared.dag.order() {
        if !is_synchronous(plan, id) {
            continue;
        }
        let Some(rec) = records.get(id) else {
            continue;
        };
        // Backfilling (a frontier) or held (neither frontier nor error).
        let eligible = rec.error.is_none();
        if !eligible {
            continue;
        }
        let blocked = shared
            .dag
            .sources(id)
            .iter()
            .any(|src| is_synchronous(plan, src) && records.contains_key(src));
        if blocked {
            continue;
        }
        ready.push(id.clone());
        if ready.len() >= MAX_STEP_CANDIDATES {
            break;
        }
    }

    if ready.is_empty() {
        return Ok(Built {
            streams: Vec::new(),
            changes: base_changes,
            records: RecordChanges::new(),
            report: Report::default(),
        });
    }

    // Fetch extents for the candidate slice in one bulk query to size the step.
    let mut driving: BTreeSet<StreamId> = BTreeSet::new();
    for id in &ready {
        let template = &plan.templates[&id.template];
        for b in plan.bindings_of(id) {
            if template.roles[&b.role].driving
                && let Some(&sid) = shared.ids.get(&b.stream)
            {
                driving.insert(sid);
            }
        }
    }
    let view = building(&base_changes);
    let extents_map: BTreeMap<StreamId, Extent> = if driving.is_empty() {
        BTreeMap::new()
    } else {
        let list: Vec<StreamId> = driving.into_iter().collect();
        shared
            .clock
            .time(Part::Dirty, || {
                view::extent(shared.store, &view, Some(&list), Interval::ALL)
            })?
            .into_iter()
            .map(|e| (e.stream, e))
            .collect()
    };

    // Select a bounded batch of instances whose combined estimated rows fit in
    // `budget` (always picking at least one instance, which will be time-sliced
    // if its own history exceeds `budget`).
    struct Task {
        id: InstanceId,
        cursor: Option<Time>,
        is_held_unblocked: bool,
        budget: usize,
        est_rows: u64,
    }
    let mut tasks: Vec<Task> = Vec::new();
    let mut accumulated = 0u64;
    for id in ready {
        let template = &plan.templates[&id.template];
        let mut est_rows = 0u64;
        for b in plan.bindings_of(&id) {
            if template.roles[&b.role].driving
                && let Some(&sid) = shared.ids.get(&b.stream)
            {
                est_rows = est_rows.saturating_add(extents_map.get(&sid).map_or(0, |e| e.count));
            }
        }
        if !tasks.is_empty() && accumulated.saturating_add(est_rows) > budget as u64 {
            break;
        }
        let rec = &records[&id];
        let (cursor, is_held_unblocked) = match rec.frontier {
            Some(UNBOUNDED_START) => (None, false),
            Some(frontier) => (Some(frontier), false),
            None => (None, true),
        };
        let remaining_budget = budget.saturating_sub(accumulated as usize).max(1);
        let task_budget = if est_rows > remaining_budget as u64 {
            budget
        } else {
            remaining_budget
        };
        accumulated = accumulated.saturating_add(est_rows);
        tasks.push(Task {
            id,
            cursor,
            is_held_unblocked,
            budget: task_budget,
            est_rows,
        });
        if accumulated >= budget as u64 {
            break;
        }
    }

    if let Some(progress) = shared.progress {
        progress.set_instances_total(tasks.len() as u64);
    }

    let board = Mutex::new((
        base_changes,
        RecordChanges::new(),
        Report::default(),
        None::<crate::repair::Error>,
    ));

    let thread_pool = pool(shared.settings.threads)?;
    thread_pool.scope(|scope| {
        for task in tasks {
            let board = &board;
            let extents_map = &extents_map;
            scope.spawn(move |_| {
                let res = run_task(
                    shared,
                    &task.id,
                    task.cursor,
                    task.is_held_unblocked,
                    task.budget,
                    task.est_rows,
                    extents_map,
                );
                let mut guard = board.lock().expect("backfill board lock");
                if guard.3.is_some() {
                    return;
                }
                match res {
                    Ok(visited) => {
                        if let Some(changes) = &visited.changes
                            && let Err(e) = shared.clock.time(Part::Comparison, || {
                                guard.0.replace(&visited.owned, changes)
                            })
                        {
                            guard.3 = Some(e.into());
                            return;
                        }
                        if shared.records.get(&task.id) != visited.record.as_ref() {
                            guard.1.insert(task.id.clone(), visited.record.clone());
                        }
                        if let Some(progress) = shared.progress {
                            progress.instance_done(
                                visited.report.evaluated.len() as u64,
                                visited.report.output_rows,
                            );
                        }
                        guard.2.instances.insert(task.id, visited.report);
                    }
                    Err(e) => {
                        guard.3 = Some(e);
                    }
                }
            });
        }
    });

    let (changes, record_changes, report, error) = board.into_inner().expect("backfill board lock");
    if let Some(e) = error {
        return Err(e);
    }
    Ok(Built {
        streams: Vec::new(),
        changes,
        records: record_changes,
        report,
    })
}

fn run_task(
    shared: &Shared,
    id: &InstanceId,
    cursor: Option<Time>,
    is_held_unblocked: bool,
    budget: usize,
    est_rows: u64,
    extents_map: &BTreeMap<StreamId, Extent>,
) -> Result<Visited> {
    let template = &shared.plan.templates[&id.template];
    let record = &shared.records[id];
    let changes = Changes::new(shared.base);
    let mut work = Work::new(
        shared,
        id,
        template,
        changes,
        record.reflects,
        Some(record.definition.clone()),
    )?;

    // Own-ports instances or small newly-unblocked held instances evaluate
    // through normal `bring()`.
    if has_own_ports(shared.plan, id) || (is_held_unblocked && est_rows <= budget as u64) {
        return work.bring();
    }

    let definition = shared.plan.digest(id).unwrap_or_default().to_owned();
    let outcome = work.bring_backfill_slice(cursor, budget, extents_map)?;
    match outcome {
        SliceOutcome::Done => {
            let owned = shared.owned(id)?;
            let mut visited = work.finish_ok(owned);
            visited.record = None;
            Ok(visited)
        }
        SliceOutcome::More(next_cursor) => {
            let owned = shared.owned(id)?;
            let mut visited = work.finish_ok(owned);
            visited.record = Some(Record {
                definition,
                reflects: record.reflects,
                frontier: Some(next_cursor),
                error: None,
            });
            visited.report.status = Status::Backfilling;
            Ok(visited)
        }
        SliceOutcome::Failed(stop) => work.finish_err(stop, Interval::ALL.into()),
    }
}

/// Ensures every instance that was not touched in a backfill step keeps an
/// accurate status entry only for touched instances (`Report` holds touched).
#[allow(dead_code)]
fn _status_check(_: InstanceReport) {}
