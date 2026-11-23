//! Instances visited in DAG order, those that are ready at once in
//! parallel, on a rayon pool of the epoch's own (decision 5).
//!
//! An instance is ready when every instance it reads from has had its turn.
//! Its task reads the epoch so far on the streams it touches, which holds
//! the changes of every instance it reads from; each task writes only the
//! streams it owns, so merging them in any order gives the same epoch.

use crate::instance::{self, Shared};
use crate::{Error, InstanceReport, Result};
use escapement_plan::{Freshness, InstanceId};
use escapement_series::{Changes, Record, RecordChanges};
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
    /// For each instance, how many of those it reads from have not had
    /// their turn.
    waiting: BTreeMap<InstanceId, AtomicUsize>,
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
    let job = Job {
        shared,
        board: Mutex::new(Board {
            changes,
            after: BTreeMap::new(),
            records: RecordChanges::new(),
            report: BTreeMap::new(),
            error: None,
        }),
        waiting: dag
            .order()
            .iter()
            .map(|id| (id.clone(), AtomicUsize::new(dag.sources(id).len())))
            .collect(),
    };
    pool(shared.settings.threads)?.scope(|scope| {
        for id in dag.order() {
            if dag.sources(id).is_empty() {
                spawn(scope, &job, id);
            }
        }
    });
    let mut board = job.board.into_inner().expect("the board's lock");
    match board.error.take() {
        Some(e) => Err(e),
        None => Ok(board),
    }
}

fn spawn<'s>(scope: &Scope<'s>, job: &'s Job<'s>, id: &'s InstanceId) {
    scope.spawn(move |scope| {
        job.visit(id);
        for reader in job.shared.dag.readers(id) {
            if job.waiting[reader].fetch_sub(1, Ordering::AcqRel) == 1 {
                spawn(scope, job, reader);
            }
        }
    });
}

impl Job<'_> {
    fn visit(&self, id: &InstanceId) {
        let shared = self.shared;
        let prepared = (|| {
            let touched = shared.touched(id)?;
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
            Ok(Some((held, board.changes.restrict(&touched))))
        })();
        let visited = match prepared {
            Ok(Some((held, changes))) => instance::visit(shared, id, held, changes),
            Ok(None) => return,
            Err(e) => Err(e),
        };
        let mut board = self.board.lock().expect("the board's lock");
        let visited = match visited {
            Ok(v) => v,
            Err(e) => {
                board.error.get_or_insert(e);
                return;
            }
        };
        let started = std::time::Instant::now();
        if let Some(changes) = &visited.changes
            && let Err(e) = board.changes.replace(&visited.owned, changes)
        {
            board.error.get_or_insert(e.into());
            return;
        }
        shared.clock.add(crate::Part::Comparison, started);
        if shared.records.get(id) != visited.record.as_ref() {
            board.records.insert(id.clone(), visited.record.clone());
        }
        board.after.insert(id.clone(), visited.record);
        board.report.insert(id.clone(), visited.report);
    }
}
