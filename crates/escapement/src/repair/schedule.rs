//! A pass's candidates visited in DAG order, those that are ready at once
//! in parallel, on a rayon pool of the pass's own (decision 5): lent to
//! it for the pass, never shared with another pass in progress ([`Lent`]).
//!
//! Instances are visited in groups: the instances of one template at one
//! depth of the DAG, its longest path from an instance that reads no
//! other. No instance of a group reads another, since that would put them
//! at different depths. A group is ready when every group it reads from has
//! had its turn. Each instance reads the pass so far on the streams it
//! touches, which holds the changes of every instance it reads from, and
//! writes only the streams it owns, so merging them in any order gives the
//! same pass.
//!
//! Only candidates take a turn. A pass starts with those it knows of
//! (`repair::live_on`), and an instance whose turn changes its output or
//! its record makes its readers candidates as it merges, before their
//! groups are ready. A group with no candidate is passed over.
//!
//! A group's turn has four steps:
//!
//! ```text
//!   begin     each instance, in parallel: held, kept, current, or its
//!             dirty windows (instance::begin)
//!   read      what the dirty ones will read, in parts of at most
//!             Settings::read_span of stream time: one Store::range call for the
//!             inputs and stored outputs of a part, one Store::edges call
//!             for its Latest roles (prefetch::Prefetched)
//!   start     each dirty instance of the part, in parallel, reading from
//!             memory what was read for it, as far as its one run; one
//!             with more runs than one makes them alone (Dirty::start)
//!   send      the waiting runs, packed into messages of up to the row
//!             budget, at least one for each run the executor makes at
//!             once; each instance then takes its answer (Job::message)
//! ```
//!
//! The pass's budget (`repair::Budget`) is checked before each part is
//! read: once it is spent, the instances of the parts not yet read take
//! no reads, and in a live pass get frontiers at their earliest dirty
//! windows (`Dirty::postpone`). In a live pass an instance that reads
//! alone, or whose reads span more than a sixteenth of `read_span`
//! ([`COUNTED`]), counts what it would read first and reads alone
//! (`Dirty::start`). The budget bounds reads only: the differences each turn
//! merges are counted for the pass's status and note, not charged.
//!
//! Grouping changes how many queries and worker messages an epoch makes,
//! never what it builds: an instance reads the same rows whether they come
//! from its own query or the group's, one whose reads cannot be told in
//! advance (it reads its own output, or is computed whole, or reads too
//! much) reads alone through the same store, and one that does not get a
//! `Done` answer from a shared message runs alone again.

use crate::exec::{Attempt, Outcome, OutputRow, Run};
use crate::plan::InstanceId;
use crate::repair::instance::{self, Begun, Caps, Dirty, Pending, Shared, Started, Visited};
use crate::repair::prefetch::{Prefetched, Wanted};
use crate::repair::{Error, InstanceReport, Part, Result};
use crate::series::{Changes, Record, RecordChanges};
use rayon::prelude::*;
use rayon::{Scope, ThreadPool, ThreadPoolBuilder};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

/// In a live pass, an instance whose reads span more than `read_span /
/// COUNTED` of stream time reads alone, counted against the budget before
/// it reads. Sixteen keeps a write's windows (on Eichler a few six-hour
/// buckets against `read_span`'s 1,024 hours) sharing reads with no count,
/// and sends a correction over days to be counted.
pub(crate) const COUNTED: u128 = 16;

/// What the tasks have done.
pub(crate) struct Board {
    /// The pass so far.
    pub changes: Changes,
    /// Each finished instance's record once its turn was over.
    pub after: BTreeMap<InstanceId, Option<Record>>,
    /// The records that change.
    pub records: RecordChanges,
    /// The instances whose turn changed their output or their record.
    pub changed: BTreeSet<InstanceId>,
    pub report: BTreeMap<InstanceId, InstanceReport>,
    /// The anchors each turn brought to the read point, for the turns
    /// that brought any ([`Visited::done`]).
    pub done: BTreeMap<InstanceId, crate::geometry::IntervalSet>,
    /// The instances that take a turn: grows as turns change things.
    candidates: BTreeSet<InstanceId>,
    error: Option<Error>,
}

struct Job<'a> {
    shared: &'a Shared<'a>,
    board: Mutex<Board>,
    /// Each instance's group.
    of: &'a BTreeMap<InstanceId, usize>,
    /// The groups that read from each group.
    readers: &'a [Vec<usize>],
    /// For each group, how many of those it reads from have not had their
    /// turn.
    waiting: Vec<AtomicUsize>,
}

/// The pools of each size no pass is using.
fn idle() -> &'static Mutex<BTreeMap<usize, Vec<ThreadPool>>> {
    static IDLE: OnceLock<Mutex<BTreeMap<usize, Vec<ThreadPool>>>> = OnceLock::new();
    IDLE.get_or_init(Mutex::default)
}

/// A pool of `threads` threads lent to one pass until dropped: an idle
/// one, or a new one when every pool of that size is in use.
///
/// Never shared by two passes at once. A rayon thread that waits, for a
/// scope to complete or for the other half of a parallel iterator, runs
/// queued work meanwhile, and on a pool two passes share that can be the
/// other pass's: a build run held for minutes then sits on the stack of a
/// thread whose own pass has ended, and that pass cannot return until the
/// run does. Two build passes in flight (`evaluator::IN_FLIGHT`), a live
/// pass beside them and the passes of other engines in the process each
/// have their own, so none waits on another's runs. Pools are kept for
/// the next pass, so a process holds as many of a size as it ever ran
/// passes of that size at once.
struct Lent {
    threads: usize,
    pool: Option<ThreadPool>,
}

impl Lent {
    fn new(threads: usize) -> Result<Self> {
        let threads = threads.max(1);
        let pool = idle()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_mut(&threads)
            .and_then(Vec::pop);
        let pool = match pool {
            Some(pool) => pool,
            None => ThreadPoolBuilder::new()
                .num_threads(threads)
                .thread_name(|i| format!("escapement-repair-{i}"))
                .build()
                .map_err(|e| Error::Invalid(format!("could not start the repair threads: {e}")))?,
        };
        Ok(Self {
            threads,
            pool: Some(pool),
        })
    }
}

impl std::ops::Deref for Lent {
    type Target = ThreadPool;

    fn deref(&self) -> &ThreadPool {
        self.pool.as_ref().expect("lent until dropped")
    }
}

impl Drop for Lent {
    /// Gives the pool back, also when the pass unwinds: a rayon scope
    /// returns or unwinds only once all of its work has ended, so the pool
    /// holds none of this pass's.
    fn drop(&mut self) {
        if let Some(pool) = self.pool.take() {
            idle()
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(self.threads)
                .or_default()
                .push(pool);
        }
    }
}

/// Visits `candidates`, and the readers of every instance whose turn
/// changes something, on top of `changes`.
pub(crate) fn run(
    shared: &Shared,
    changes: Changes,
    candidates: BTreeSet<InstanceId>,
) -> Result<Board> {
    if let Some(progress) = shared.progress {
        progress.set_instances_total(candidates.len() as u64);
    }
    // Kept with the plan: worked out once, not in every epoch.
    let groups = shared
        .plan
        .groups()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let mut waiting: Vec<usize> = vec![0; groups.groups.len()];
    for r in groups.readers.iter().flatten() {
        waiting[*r] += 1;
    }
    let job = Job {
        shared,
        board: Mutex::new(Board {
            changes,
            after: BTreeMap::new(),
            records: RecordChanges::new(),
            changed: BTreeSet::new(),
            report: BTreeMap::new(),
            done: BTreeMap::new(),
            candidates,
            error: None,
        }),
        of: &groups.of,
        readers: &groups.readers,
        waiting: waiting.iter().map(|w| AtomicUsize::new(*w)).collect(),
    };
    let threads = match shared.slices {
        Some(_) => shared.settings.build_threads,
        None => shared.settings.threads,
    };
    Lent::new(threads)?.scope(|scope| {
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
        // Every group this one reads from has merged, so its candidates
        // are all known. Found from the candidates, not the group, so that
        // a pass that changes one reading does not walk 30,000 cleaners.
        let ids: Vec<InstanceId> = {
            let board = self.board.lock().expect("the board's lock");
            board
                .candidates
                .iter()
                .filter(|id| self.of.get(*id) == Some(&group))
                .cloned()
                .collect()
        };
        if ids.is_empty() {
            return;
        }
        if let Err(e) = self.visit_group(&ids) {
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
        let starts: Vec<(Caps, Changes)> = {
            let board = self.board.lock().expect("the board's lock");
            if board.error.is_some() {
                return Ok(());
            }
            ids.iter()
                .zip(&touched)
                .map(|(id, touched)| {
                    // Section 1, holds: the cap from each input's record as
                    // its turn left it, or as the pass found it when it
                    // took no turn; and as the pass found them all, which
                    // tells a build pass whether the instance was held at
                    // its cap.
                    let (plan, dag, records) = (shared.plan, shared.dag, shared.records);
                    let now = instance::cap(plan, dag, id, |s| match board.after.get(s) {
                        Some(after) => after.as_ref().map(|r| r.frontier),
                        None => records.get(s).map(|r| r.frontier),
                    });
                    let was = instance::cap(plan, dag, id, |s| records.get(s).map(|r| r.frontier));
                    (Caps { now, was }, board.changes.restrict(touched))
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
            .map(|(id, (caps, changes))| instance::begin(shared, &prefetched, id, caps, changes))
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
        // In a live pass, an instance whose reads span more than this
        // reads alone, counted against the budget first (`Dirty::start`):
        // a large change goes to building rather than into a part. Smaller
        // ones, a write's few windows, share reads uncounted, and a part
        // passes the budget by at most its `read_span`.
        let counted = match shared.slices {
            None => limit / COUNTED,
            Some(_) => u128::MAX,
        };
        let sizes: Vec<Option<u128>> = dirty.par_iter().map(Dirty::size).collect();
        let mut alone: Vec<Dirty> = Vec::new();
        let mut parts: Vec<Vec<Dirty>> = Vec::new();
        let mut held = 0;
        for (d, size) in dirty.into_iter().zip(sizes) {
            let Some(size) = size.filter(|s| *s <= counted) else {
                alone.push(d.alone());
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
            if shared.budget.spent() {
                // Section 4: nothing more is read once the budget is
                // spent, and the work left builds instead; except a build
                // pass's turns on built sides, which run alone
                // ([`Dirty::built_side`]).
                let rest = part.into_iter().chain(alone.take().into_iter().flatten());
                let (run, later): (Vec<Dirty>, Vec<Dirty>) = rest.partition(Dirty::built_side);
                let visited = later.into_iter().map(|d| (d.id(), d.postpone())).collect();
                self.merge_all(visited)?;
                if run.is_empty() {
                    continue;
                }
                part = Vec::new();
                alone = Some(run.into_iter().map(Dirty::alone).collect());
            }
            prefetched.clear();
            self.read(&prefetched, &part)?;
            part.extend(alone.take().into_iter().flatten());
            let started = part
                .into_par_iter()
                .map(|d| Ok((d.id(), d.start()?)))
                .collect::<Result<Vec<_>>>()?;
            let mut visited = Vec::with_capacity(started.len());
            let mut pending = Vec::new();
            for (id, s) in started {
                match s {
                    Started::Done(v) => visited.push((id, v)),
                    Started::Run(p) => pending.push(p),
                }
            }
            visited.extend(self.send(pending)?);
            self.merge_all(visited)?;
        }
        Ok(())
    }

    /// Evaluates the runs of `pending`, packed in order into messages of up
    /// to the row budget and, in a build pass, the run's windows
    /// ([`Shared::run_windows`]), and at least as many messages as the
    /// executor evaluates at once when there are that many instances: each
    /// instance's turn.
    fn send<'p>(&self, pending: Vec<Pending<'p>>) -> Result<Vec<(&'p InstanceId, Visited)>> {
        if pending.is_empty() {
            return Ok(Vec::new());
        }
        let budget = self.shared.run_rows();
        let most_windows = self.shared.run_windows();
        let most = pending
            .len()
            .div_ceil(self.shared.executor.parallelism().max(1));
        let mut messages: Vec<Vec<Pending>> = Vec::new();
        let (mut rows, mut windows) = (0usize, 0usize);
        for p in pending {
            let (n, w) = (p.input().len(), p.windows().len());
            match messages.last_mut() {
                Some(m)
                    if m.len() < most
                        && rows + n <= budget
                        && windows.saturating_add(w) <= most_windows =>
                {
                    rows += n;
                    windows += w;
                    m.push(p);
                }
                _ => {
                    (rows, windows) = (n, w);
                    messages.push(vec![p]);
                }
            }
        }
        let visited = messages
            .into_par_iter()
            .map(|m| self.message(m))
            .collect::<Result<Vec<_>>>()?;
        Ok(visited.into_iter().flatten().collect())
    }

    /// Evaluates one message of the runs of `pending`, all of one template.
    ///
    /// An instance keeps only a `Done` outcome from a message it shares
    /// with others. Any other answer, its own failure or the whole
    /// message's, and its run is made again alone under the rules every run
    /// alone follows: a crash or a timeout tried once more, a raise naming
    /// its windows. Its record and report are then what they would have
    /// been had it never shared a message, failure messages included, which
    /// carry what the run printed. What sharing costs a failure is time:
    /// the others of a message that crashes or times out run again alone,
    /// after waiting for it.
    fn message<'p>(&self, mut pending: Vec<Pending<'p>>) -> Result<Vec<(&'p InstanceId, Visited)>> {
        if pending.len() == 1 {
            let p = pending.pop().expect("one instance");
            let id = p.id();
            let visited = p.finish(None)?;
            return Ok(vec![(id, visited)]);
        }
        let run = Run {
            context: pending[0].context(),
            windows: pending.iter().flat_map(|p| p.windows()).cloned().collect(),
            rows: pending.iter().flat_map(|p| p.input()).cloned().collect(),
            stored: pending.iter().flat_map(|p| p.stored()).cloned().collect(),
        };
        let executor = self.shared.executor;
        let attempt = {
            let _entered = self.shared.enter();
            (self.shared.clock).time(Part::Executor, || executor.evaluate(&run))?
        };
        drop(run);
        let (mut outcomes, mut outputs) = match attempt {
            Attempt::Finished(result) => {
                let mut outputs: BTreeMap<String, Vec<OutputRow>> = BTreeMap::new();
                for row in result.outputs {
                    outputs.entry(row.instance.clone()).or_default().push(row);
                }
                (result.instances, outputs)
            }
            Attempt::Failed(_) => (BTreeMap::new(), BTreeMap::new()),
        };
        let answered: Vec<_> = pending
            .into_iter()
            .map(|p| {
                let key = &p.id().key;
                let answer = match outcomes.remove(key) {
                    Some(o @ Outcome::Done { .. }) => {
                        Some((o, outputs.remove(key).unwrap_or_default()))
                    }
                    _ => None,
                };
                (p, answer)
            })
            .collect();
        answered
            .into_par_iter()
            .map(|(p, answer)| {
                let id = p.id();
                let visited = match answer {
                    Some((outcome, rows)) => p.finish(Some((&outcome, rows)))?,
                    None => p.finish(None)?,
                };
                Ok((id, visited))
            })
            .collect()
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

    /// Takes instance `id`'s turn into the pass. A turn that changes its
    /// output or its record makes its readers candidates.
    fn merge(&self, board: &mut Board, id: &InstanceId, visited: Visited) -> Result<()> {
        let mut changed = false;
        if let Some(changes) = &visited.changes {
            changed = !changes.is_empty();
            (self.shared.clock).time(Part::Comparison, || {
                board.changes.replace(&visited.owned, changes)
            })?;
        }
        if self.shared.records.get(id) != visited.record.as_ref() {
            changed = true;
            board.records.insert(id.clone(), visited.record.clone());
        }
        if changed {
            board.changed.insert(id.clone());
            board
                .candidates
                .extend(self.shared.dag.readers(id).iter().cloned());
        }
        if let Some(progress) = self.shared.progress {
            progress.instance_done(
                visited.report.evaluated.len() as u64,
                visited.report.output_rows,
                self.shared.budget.charged(),
                board.changes.len() as u64,
            );
        }
        if !visited.done.is_empty() {
            board.done.insert(id.clone(), visited.done);
        }
        board.after.insert(id.clone(), visited.record);
        board.report.insert(id.clone(), visited.report);
        Ok(())
    }
}
