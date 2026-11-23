//! Instances visited in DAG order, those that are ready at once in
//! parallel, on a rayon pool of the epoch's own (decision 5).
//!
//! Instances are visited in groups: with [`crate::Settings::share_runs`],
//! the instances of one template at one depth of the DAG, its longest path
//! from an instance that reads no other, and otherwise one instance each.
//! No instance of a group reads another, since that would put them at
//! different depths. A group is ready when every group it reads from has
//! had its turn. Each instance's work reads the epoch so far on the streams
//! it touches, which holds the changes of every instance it reads from; each
//! writes only the streams it owns, so merging them in any order gives the
//! same epoch.
//!
//! The instances of a group whose dirty windows fit in one run share runs,
//! packed in order up to the row budget; one that reads its own output and
//! carries a change past them goes on alone. A run's
//! failure is pinned on the instances that cause it ([`escapement_exec::run`]),
//! and a crash or a timeout is tried again in a run alone, so each instance
//! comes to what it would have alone.

use crate::instance::{self, Begun, Pending, Shared, Visited};
use crate::{Error, InstanceReport, Part, Result};
use escapement_exec::{InputRow, Outcome, OutputRow, Run, RunResult};
use escapement_plan::{Freshness, InstanceId};
use escapement_series::{Changes, Record, RecordChanges};
use rayon::prelude::*;
use rayon::{Scope, ThreadPool, ThreadPoolBuilder};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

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
    /// Each group's instances, in DAG order.
    groups: Vec<Vec<InstanceId>>,
    /// The groups that read from each group.
    readers: Vec<Vec<usize>>,
    /// For each group, how many of those it reads from have not had their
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

/// The groups of the plan's instances, and the groups that read from each.
fn groups(shared: &Shared) -> (Vec<Vec<InstanceId>>, Vec<Vec<usize>>) {
    let dag = shared.dag;
    let mut depth: BTreeMap<&InstanceId, usize> = BTreeMap::new();
    let mut keys: BTreeMap<(usize, &str, &str), Vec<InstanceId>> = BTreeMap::new();
    for id in dag.order() {
        let d = dag
            .sources(id)
            .iter()
            .map(|s| depth[s] + 1)
            .max()
            .unwrap_or(0);
        depth.insert(id, d);
        let key = if shared.settings.share_runs {
            ""
        } else {
            id.key.as_str()
        };
        keys.entry((d, &id.template, key))
            .or_default()
            .push(id.clone());
    }
    let groups: Vec<Vec<InstanceId>> = keys.into_values().collect();
    let of: BTreeMap<&InstanceId, usize> = groups
        .iter()
        .enumerate()
        .flat_map(|(g, ids)| ids.iter().map(move |id| (id, g)))
        .collect();
    let readers = groups
        .iter()
        .map(|ids| {
            let readers: BTreeSet<usize> = ids
                .iter()
                .flat_map(|id| dag.readers(id))
                .map(|r| of[r])
                .collect();
            readers.into_iter().collect()
        })
        .collect();
    (groups, readers)
}

/// Visits every instance of the plan, on top of `changes`.
pub(crate) fn run(shared: &Shared, changes: Changes) -> Result<Board> {
    let (groups, readers) = groups(shared);
    let mut waiting: Vec<usize> = vec![0; groups.len()];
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
        groups,
        readers,
        waiting: waiting.iter().map(|w| AtomicUsize::new(*w)).collect(),
    };
    pool(shared.settings.threads)?.scope(|scope| {
        for (g, w) in waiting.iter().enumerate() {
            if *w == 0 {
                spawn(scope, &job, g);
            }
        }
    });
    let mut board = job.board.into_inner().expect("the board's lock");
    match board.error.take() {
        Some(e) => Err(e),
        None => Ok(board),
    }
}

fn spawn<'s>(scope: &Scope<'s>, job: &'s Job<'s>, group: usize) {
    scope.spawn(move |scope| {
        job.visit(group);
        for &reader in &job.readers[group] {
            if job.waiting[reader].fetch_sub(1, Ordering::AcqRel) == 1 {
                spawn(scope, job, reader);
            }
        }
    });
}

impl Job<'_> {
    fn visit(&self, group: usize) {
        let ids = &self.groups[group];
        let visited = self.visit_group(ids);
        let mut board = self.board.lock().expect("the board's lock");
        match visited {
            Ok(Some(visited)) => {
                for (id, v) in ids.iter().zip(visited) {
                    if let Err(e) = self.merge(&mut board, id, v) {
                        board.error.get_or_insert(e);
                        return;
                    }
                }
            }
            Ok(None) => {}
            Err(e) => {
                board.error.get_or_insert(e);
            }
        }
    }

    /// Each instance's turn in group `ids`, in order; `None` once the epoch
    /// has failed.
    fn visit_group(&self, ids: &[InstanceId]) -> Result<Option<Vec<Visited>>> {
        let shared = self.shared;
        let touched = ids
            .par_iter()
            .map(|id| shared.touched(id))
            .collect::<Result<Vec<_>>>()?;
        let starts: Vec<(bool, Changes)> = {
            let board = self.board.lock().expect("the board's lock");
            if board.error.is_some() {
                return Ok(None);
            }
            ids.iter()
                .zip(&touched)
                .map(|(id, touched)| {
                    // Decision 10: held while a synchronous instance it
                    // reads has a record. An asynchronous one never holds
                    // it.
                    let held = shared.dag.sources(id).iter().any(|s| {
                        let synchronous =
                            shared.plan.templates[&s.template].freshness == Freshness::Synchronous;
                        synchronous && matches!(board.after.get(s), Some(Some(_)))
                    });
                    (held, board.changes.restrict(touched))
                })
                .collect()
        };
        let begun = ids
            .par_iter()
            .zip(starts)
            .map(|(id, (held, changes))| instance::begin(shared, id, held, changes))
            .collect::<Result<Vec<_>>>()?;

        let mut visited: Vec<Option<Visited>> = Vec::with_capacity(ids.len());
        let mut pending: Vec<(usize, Pending)> = Vec::new();
        for (i, b) in begun.into_iter().enumerate() {
            match b {
                Begun::Done(v) => visited.push(Some(v)),
                Begun::Run(p) => {
                    visited.push(None);
                    pending.push((i, p));
                }
            }
        }
        let answers = self.shared_runs(&mut pending)?;
        let finished = pending
            .into_par_iter()
            .zip(answers)
            .map(|((i, p), (outcome, output))| Ok((i, p.finish(outcome.as_ref(), output)?)))
            .collect::<Result<Vec<_>>>()?;
        for (i, v) in finished {
            visited[i] = Some(v);
        }
        Ok(Some(
            visited
                .into_iter()
                .map(|v| v.expect("every instance's turn"))
                .collect(),
        ))
    }

    /// Evaluates the pending instances' runs, packed in order into runs of
    /// up to the row budget: each one's outcome and output rows, in order.
    fn shared_runs(
        &self,
        pending: &mut [(usize, Pending)],
    ) -> Result<Vec<(Option<Outcome>, Vec<OutputRow>)>> {
        let budget = self.shared.settings.row_budget;
        let mut batches: Vec<std::ops::Range<usize>> = Vec::new();
        let mut rows = 0usize;
        for (i, (_, p)) in pending.iter().enumerate() {
            match batches.last_mut() {
                Some(batch) if rows + p.rows() <= budget => {
                    batch.end = i + 1;
                    rows += p.rows();
                }
                _ => {
                    batches.push(i..i + 1);
                    rows = p.rows();
                }
            }
        }
        let runs: Vec<(Vec<_>, Vec<InputRow>, Vec<OutputRow>)> = batches
            .iter()
            .map(|batch| {
                let members = &mut pending[batch.clone()];
                let windows = members
                    .iter()
                    .flat_map(|(_, p)| p.windows().iter().cloned())
                    .collect();
                let mut input = Vec::with_capacity(members.iter().map(|(_, p)| p.rows()).sum());
                let mut stored = Vec::new();
                for (_, p) in members.iter_mut() {
                    let (rows, own) = p.take_input();
                    input.extend(rows);
                    stored.extend(own);
                }
                (windows, input, stored)
            })
            .collect();
        let Some((_, first)) = pending.first() else {
            return Ok(Vec::new());
        };
        let context = first.context();
        let clock = self.shared.clock;
        let executor = self.shared.executor;
        let results = runs
            .into_par_iter()
            .map(|(windows, input, stored)| {
                let started = Instant::now();
                let run = Run::new(context, windows, &input, &stored);
                let result = escapement_exec::run(executor, &run);
                clock.add(Part::Executor, started);
                Ok(result?)
            })
            .collect::<Result<Vec<RunResult>>>()?;
        let mut answers = Vec::with_capacity(pending.len());
        for (batch, mut result) in batches.into_iter().zip(results) {
            let mut output: BTreeMap<String, Vec<OutputRow>> = BTreeMap::new();
            for row in result.rows() {
                output.entry(row.instance.clone()).or_default().push(row);
            }
            for (_, p) in &pending[batch] {
                answers.push((
                    result.instances.remove(p.key()),
                    output.remove(p.key()).unwrap_or_default(),
                ));
            }
        }
        Ok(answers)
    }

    /// Takes instance `id`'s turn into the epoch.
    fn merge(&self, board: &mut Board, id: &InstanceId, visited: Visited) -> Result<()> {
        let started = Instant::now();
        if let Some(changes) = &visited.changes {
            board.changes.replace(&visited.owned, changes)?;
        }
        self.shared.clock.add(Part::Comparison, started);
        if self.shared.records.get(id) != visited.record.as_ref() {
            board.records.insert(id.clone(), visited.record.clone());
        }
        board.after.insert(id.clone(), visited.record);
        board.report.insert(id.clone(), visited.report);
        Ok(())
    }
}
