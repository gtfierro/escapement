//! Instances visited in DAG order, those that are ready at once in
//! parallel, on a rayon pool of the epoch's own (decision 5).
//!
//! Instances are visited in groups: the instances of one template at one
//! depth of the DAG, its longest path from an instance that reads no
//! other. No instance of a group reads another, since that would put them
//! at different depths. A group is ready when every group it reads from has
//! had its turn. Each instance reads the epoch so far on the streams it
//! touches, which holds the changes of every instance it reads from, and
//! writes only the streams it owns, so merging them in any order gives the
//! same epoch.
//!
//! A group's turn has three steps:
//!
//! ```text
//!   begin     each instance, in parallel: held, kept, current, or its
//!             dirty windows (instance::begin)
//!   read      what the dirty ones will read, in parts of at most
//!             Settings::read_span of stream time: one Store::range call for the
//!             inputs and stored outputs of a part, one Store::edges call
//!             for its Latest roles (prefetch::Prefetched)
//!   bring     each dirty instance of the part, in parallel, reading from
//!             memory what was read for it
//! ```
//!
//! Grouping changes how many queries an epoch issues, never what it
//! builds: an instance reads the same rows whether they come from its own
//! query or the group's, and one whose reads cannot be told in advance (it
//! reads its own output, or is computed whole, or reads too much) reads
//! alone through the same store.

use crate::plan::{Freshness, InstanceId};
use crate::repair::instance::{self, Begun, Dirty, Shared, Visited};
use crate::repair::prefetch::{Prefetched, Wanted};
use crate::repair::{Error, InstanceReport, Part, Result};
use crate::series::{Changes, Record, RecordChanges};
use rayon::prelude::*;
use rayon::{Scope, ThreadPool, ThreadPoolBuilder};
use std::collections::{BTreeMap, BTreeSet};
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

/// The groups of the plan's instances, in DAG order, and the groups that
/// read from each.
fn groups(shared: &Shared) -> (Vec<Vec<InstanceId>>, Vec<Vec<usize>>) {
    let dag = shared.dag;
    let mut depth: BTreeMap<&InstanceId, usize> = BTreeMap::new();
    let mut keys: BTreeMap<(usize, &str), Vec<InstanceId>> = BTreeMap::new();
    for id in dag.order() {
        let d = dag
            .sources(id)
            .iter()
            .map(|s| depth[s] + 1)
            .max()
            .unwrap_or(0);
        depth.insert(id, d);
        keys.entry((d, &id.template)).or_default().push(id.clone());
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
    if let Some(progress) = shared.progress {
        progress.set_instances_total(shared.dag.order().len() as u64);
    }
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
        if let Err(e) = self.visit_group(ids) {
            let mut board = self.board.lock().expect("the board's lock");
            board.error.get_or_insert(e);
        }
    }

    /// Each instance's turn in group `ids`, merged into the board as it
    /// ends. Stops early once the epoch has failed.
    fn visit_group(&self, ids: &[InstanceId]) -> Result<()> {
        let shared = self.shared;
        let touched = ids
            .par_iter()
            .map(|id| shared.touched(id))
            .collect::<Result<Vec<_>>>()?;
        let starts: Vec<(bool, Changes)> = {
            let board = self.board.lock().expect("the board's lock");
            if board.error.is_some() {
                return Ok(());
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
        // Every instance of the group reads through this one store, which
        // holds what is read for the part being brought; declared before
        // the instances' work, which borrows it.
        let prefetched = Prefetched::new(shared.store, shared.base);
        let begun = ids
            .par_iter()
            .zip(starts)
            .map(|(id, (held, changes))| instance::begin(shared, &prefetched, id, held, changes))
            .collect::<Result<Vec<_>>>()?;
        let mut dirty: Vec<Dirty> = Vec::new();
        let mut done: Vec<(&InstanceId, Visited)> = Vec::new();
        for (id, b) in ids.iter().zip(begun) {
            match b {
                Begun::Done(v) => done.push((id, v)),
                Begun::Dirty(d) => dirty.push(d),
            }
        }
        self.merge_all(done)?;
        if dirty.is_empty() {
            return Ok(());
        }

        // The parts: consecutive instances that read together, each part
        // at most `read_span` of stream time. Those whose reads cannot be
        // told, or are larger, are brought with the first part, reading
        // through to the store.
        let limit = u128::from(shared.settings.read_span);
        let sizes: Vec<Option<u128>> = dirty.par_iter().map(Dirty::size).collect();
        let mut alone: Vec<Dirty> = Vec::new();
        let mut parts: Vec<Vec<Dirty>> = Vec::new();
        let mut held = 0;
        for (d, size) in dirty.into_iter().zip(sizes) {
            let Some(size) = size else {
                alone.push(d);
                continue;
            };
            if parts.is_empty() || held + size > limit {
                parts.push(Vec::new());
                held = 0;
            }
            held += size;
            parts.last_mut().expect("a part").push(d);
        }
        if parts.is_empty() {
            parts.push(Vec::new());
        }
        let mut alone = Some(alone);
        for mut part in parts {
            if self.failed() {
                return Ok(());
            }
            prefetched.clear();
            self.read(&prefetched, &part)?;
            part.extend(alone.take().into_iter().flatten());
            let visited = part
                .into_par_iter()
                .map(|d| Ok((d.id(), d.bring()?)))
                .collect::<Result<Vec<_>>>()?;
            self.merge_all(visited)?;
        }
        Ok(())
    }

    /// Reads what the instances of `part`, every one sharing its reads,
    /// will read into `prefetched`: for instant anchors their candidates
    /// first, then their inputs and stored outputs.
    fn read(&self, prefetched: &Prefetched, part: &[Dirty]) -> Result<()> {
        let clock = self.shared.clock;
        let candidates: Vec<_> = part.iter().flat_map(Dirty::candidate_reads).collect();
        if !candidates.is_empty() {
            clock.time(Part::Reads, || {
                prefetched.read(&Wanted {
                    inputs: candidates,
                    ..Wanted::default()
                })
            })?;
        }
        let wanted = part
            .par_iter()
            .map(Dirty::wanted)
            .collect::<Result<Vec<_>>>()?;
        let mut all = Wanted::default();
        for w in &wanted {
            all.extend(w);
        }
        clock.time(Part::Reads, || prefetched.read(&all))?;
        Ok(())
    }

    fn failed(&self) -> bool {
        self.board.lock().expect("the board's lock").error.is_some()
    }

    /// Takes each of `visited` into the epoch, in order.
    fn merge_all(&self, visited: Vec<(&InstanceId, Visited)>) -> Result<()> {
        let mut board = self.board.lock().expect("the board's lock");
        for (id, v) in visited {
            self.merge(&mut board, id, v)?;
        }
        Ok(())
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
