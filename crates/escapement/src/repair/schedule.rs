//! Instances visited in DAG order, those that are ready at once in
//! parallel, on a rayon pool of the epoch's own (decision 5).
//!
//! Each instance is scheduled individually as soon as every instance it reads
//! from has had its turn. Each task reads the epoch so far on the streams it
//! touches, which holds the changes of every instance it reads from, and
//! writes only the streams it owns, so merging ready instances in any order
//! gives the same epoch.
//!
//! TODO: If plans with tens of thousands of short streams (especially on
//! Postgres) become query- or IPC-bound, consider maintaining lightweight
//! per-stream `(count, min_time, max_time)` stats to plan bulk reads and
//! pack small same-template instances into multi-instance runs.

use crate::plan::{Freshness, InstanceId};
use crate::repair::instance::{self, Shared, Visited};
use crate::repair::{Error, InstanceReport, Part, Result};
use crate::series::{Changes, Record, RecordChanges};
use rayon::{Scope, ThreadPool, ThreadPoolBuilder};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

/// What the tasks have done.
pub(crate) struct Board {
    /// The epoch so far.
    pub changes: Changes,
    /// Each finished instance's record once its turn was over.
    pub after: BTreeMap<InstanceId, Option<Record>>,
    /// The records that change.
    pub records: RecordChanges,
    pub report: BTreeMap<InstanceId, InstanceReport>,
    error: Option<Error>,
}

struct Job<'a> {
    shared: &'a Shared<'a>,
    board: Mutex<Board>,
    /// Instances in DAG order.
    instances: Vec<InstanceId>,
    /// The instances that read from each instance, by index in `instances`.
    readers: Vec<Vec<usize>>,
    /// For each instance, how many of those it reads from have not had their
    /// turn.
    waiting: Vec<AtomicUsize>,
}

/// A pool of `threads` threads, made once for each size.
fn pool(threads: usize) -> Result<Arc<ThreadPool>> {
    static POOLS: OnceLock<Mutex<BTreeMap<usize, Arc<ThreadPool>>>> = OnceLock::new();
    let threads = threads.max(1);
    let mut pools = POOLS
        .get_or_init(Mutex::default)
        .lock()
        .expect("the pools' lock");
    if let Some(pool) = pools.get(&threads) {
        return Ok(pool.clone());
    }
    let pool = ThreadPoolBuilder::new()
        .num_threads(threads)
        .thread_name(|i| format!("escapement-repair-{i}"))
        .build()
        .map_err(|e| Error::Invalid(format!("could not start the repair threads: {e}")))?;
    let pool = Arc::new(pool);
    pools.insert(threads, pool.clone());
    Ok(pool)
}

/// Visits every instance of the plan, on top of `changes`.
pub(crate) fn run(shared: &Shared, changes: Changes) -> Result<Board> {
    let dag = shared.dag;
    let instances: Vec<InstanceId> = dag.order().to_vec();
    if let Some(progress) = shared.progress {
        progress.set_instances_total(instances.len() as u64);
    }
    let of: BTreeMap<&InstanceId, usize> = instances
        .iter()
        .enumerate()
        .map(|(i, id)| (id, i))
        .collect();
    let readers: Vec<Vec<usize>> = instances
        .iter()
        .map(|id| dag.readers(id).iter().map(|r| of[r]).collect())
        .collect();
    let mut waiting: Vec<usize> = vec![0; instances.len()];
    for r in readers.iter().flatten() {
        waiting[*r] += 1;
    }
    let job = Job {
        shared,
        board: Mutex::new(Board {
            changes,
            after: BTreeMap::new(),
            records: RecordChanges::new(),
            report: BTreeMap::new(),
            error: None,
        }),
        instances,
        readers,
        waiting: waiting.iter().map(|w| AtomicUsize::new(*w)).collect(),
    };
    pool(shared.settings.threads)?.scope(|scope| {
        for (i, w) in waiting.iter().enumerate() {
            if *w == 0 {
                spawn(scope, &job, i);
            }
        }
    });
    let mut board = job.board.into_inner().expect("the board's lock");
    match board.error.take() {
        Some(e) => Err(e),
        None => Ok(board),
    }
}

fn spawn<'s>(scope: &Scope<'s>, job: &'s Job<'s>, index: usize) {
    scope.spawn(move |scope| {
        job.visit(index);
        for &reader in &job.readers[index] {
            if job.waiting[reader].fetch_sub(1, Ordering::AcqRel) == 1 {
                spawn(scope, job, reader);
            }
        }
    });
}

impl Job<'_> {
    fn visit(&self, index: usize) {
        let id = &self.instances[index];
        let visited = self.visit_one(id);
        let mut board = self.board.lock().expect("the board's lock");
        match visited {
            Ok(Some(v)) => {
                if let Err(e) = self.merge(&mut board, id, v) {
                    board.error.get_or_insert(e);
                }
            }
            Ok(None) => {}
            Err(e) => {
                board.error.get_or_insert(e);
            }
        }
    }

    /// One instance's turn; `None` once the epoch has failed.
    fn visit_one(&self, id: &InstanceId) -> Result<Option<Visited>> {
        let shared = self.shared;
        let touched = shared.touched(id)?;
        let (held, changes) = {
            let board = self.board.lock().expect("the board's lock");
            if board.error.is_some() {
                return Ok(None);
            }
            // Decision 10: held while a synchronous instance it reads has a
            // record. An asynchronous one never holds it.
            let held = shared.dag.sources(id).iter().any(|s| {
                let synchronous =
                    shared.plan.templates[&s.template].freshness == Freshness::Synchronous;
                synchronous && matches!(board.after.get(s), Some(Some(_)))
            });
            (held, board.changes.restrict(&touched))
        };
        Ok(Some(instance::visit(shared, id, held, changes)?))
    }

    /// Takes instance `id`'s turn into the epoch.
    fn merge(&self, board: &mut Board, id: &InstanceId, visited: Visited) -> Result<()> {
        if let Some(changes) = &visited.changes {
            (self.shared.clock).time(Part::Comparison, || {
                board.changes.replace(&visited.owned, changes)
            })?;
        }
        if self.shared.records.get(id) != visited.record.as_ref() {
            board.records.insert(id.clone(), visited.record.clone());
        }
        if let Some(progress) = self.shared.progress {
            progress.instance_done(
                visited.report.evaluated.len() as u64,
                visited.report.output_rows,
            );
        }
        board.after.insert(id.clone(), visited.record);
        board.report.insert(id.clone(), visited.report);
        Ok(())
    }
}
