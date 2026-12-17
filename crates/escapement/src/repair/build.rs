//! Build passes (`docs/execution.md`, "Build passes"): which instances
//! build, and how far each one's slice goes.
//!
//! A build pass reads sources at the cursor `G` and derived streams at the
//! published epoch, as a live pass does, and moves frontiers forward; it
//! does not move `G`. Its work moves in three steps:
//!
//! ```text
//!   roots   records with no failure whose frontier is short of their cap,
//!           and instances with forced anchors before their frontier and
//!           cap (a recomputation's), those with the most readers first,
//!           then the deepest, then by id
//!   size    for a batch of roots: how many input rows lie past each one's
//!           frontier, from the extents the memory keeps of source streams
//!           and, for a root that cannot take the rest at once, a count by
//!           bucket (Store::counts); each takes buckets up to its share
//!   walk    the chosen roots, and the readers their new frontiers let
//!           move, in DAG order (schedule::run), each turn a slice
//! ```
//!
//! Roots get half of `Settings::pass_rows`, `share` rows each, so that a
//! pass holds at least as many roots as the executor runs at once. The
//! other half is for the readers that follow them and the stored outputs
//! the turns compare with, all charged to the pass's budget as they are
//! read (`repair::Budget`); a reader the spent budget leaves behind is a
//! root in a later pass. The differences the turns hold are not charged:
//! the budget bounds reads. The first root always gets a slice, so every
//! pass makes progress. A slice
//! ends on a bucket boundary, or at the root's cap when its inputs hold
//! nothing more: its windows past the last reading cannot exist.
//!
//! What a slice reads is bounded by its buckets, not by a stream's
//! average: a stream that got ten times denser in its last month gets
//! slices a tenth as long there (findings 2.1).

use crate::geometry::{
    Anchors, Interval, IntervalSet, Role, Time, UNBOUNDED_END, UNBOUNDED_START, Window,
};
use crate::plan::{Active, InstanceId};
use crate::repair::instance::{self, Slice};
use crate::repair::{Error, Result, Settings};
use crate::series::{Epoch, Extent, Records, Store, StreamId, StreamKind};
use rayon::prelude::*;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// The horizon a root's first count covers, in buckets: eight days.
const HORIZON: u32 = 8;

/// The longest horizon, in buckets. A root whose slices keep coming in
/// under their share has its horizon grow by four each pass up to this.
const MOST_HORIZON: u32 = 4096;

/// How many batches of roots a pass sizes before it stops looking for
/// more to fill its half: each batch is four times the one before, so the
/// last of seven is 4,096 times the first. Each batch costs at most one
/// extent query; a batch whose roots have rows to read fills the half and
/// ends the search, so only roots with little or nothing to read take the
/// later rounds. Three rounds, as it was, took at most 168 roots a pass at
/// two workers: on Eichler 270,000 instances with nothing to read took
/// 1,608 build passes and 26 minutes.
const ROUNDS: usize = 7;

/// The most roots one pass takes: a sixty-fourth of `pass_rows` (7,812 by
/// default), at least the first batch. A turn costs something even with
/// nothing to read (its record, its report), so this bounds a pass of
/// roots that read nothing as the budget bounds one of roots that do.
fn most_roots(settings: &Settings, first_batch: usize) -> usize {
    (settings.pass_rows / 64).max(first_batch)
}

/// A root of a build pass: an instance with a record and no failure, whose
/// frontier is short of its cap; or one with anchors a recomputation forces
/// before its frontier and cap, `forced`, which it evaluates as live work
/// on its built side, a chunk at a time, before its frontier moves again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Root {
    pub id: InstanceId,
    pub frontier: Time,
    pub cap: Time,
    pub forced: Option<IntervalSet>,
}

/// The roots among `records` under `plan`, in the order they build: most
/// readers first, so that what holds the most comes back first (at
/// Eichler, the 75 cleaners the `kwh-*` instances read), then the deepest
/// in the DAG, then by id.
///
/// Deepest first, among roots holding as many readers, so that a reader
/// comes right behind its inputs. A reader is a root only once its inputs'
/// frontiers have let its cap pass its own frontier, so it never waits on
/// them; and readers rarely follow their inputs within the pass, since the
/// roots' slices usually spend the budget. Shallowest first, as it was,
/// put the 75 `kwh-*` instances behind all 30,004 other cleaners on the
/// Eichler replay: after 83 build passes none had built a window.
///
/// `forced` holds the anchors each instance's recomputation rows force. An
/// instance with forced anchors before its frontier and cap is a root for
/// those, even when failed, since its built side is current; the forced
/// anchors from its frontier on are evaluated by its slices as they pass.
pub(crate) fn roots(
    records: &Records,
    plan: &Active,
    forced: &BTreeMap<InstanceId, IntervalSet>,
) -> Result<Vec<Root>> {
    let dag = plan
        .dag()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let groups = plan
        .groups()
        .map_err(|e| Error::Invalid(format!("plan: {e}")))?;
    let mut roots = Vec::new();
    let mut taken = BTreeSet::new();
    for (id, anchors) in forced {
        if !plan.instances.contains_key(id) {
            continue;
        }
        let cap = instance::cap(plan, dag, id, |s| records.get(s).map(|r| r.frontier));
        let frontier = records.get(id).map_or(UNBOUNDED_END, |r| r.frontier);
        let built = anchors.intersect(&Interval::new(UNBOUNDED_START, frontier.min(cap)).into());
        if let Some(hull) = built.hull() {
            let order = (Reverse(dag.readers(id).len()), Reverse(groups.of[id]));
            taken.insert(id);
            roots.push((
                order,
                Root {
                    id: id.clone(),
                    frontier: hull.start,
                    cap: frontier.min(cap),
                    forced: Some(built),
                },
            ));
        }
    }
    for (id, r) in records {
        if r.error.is_some() || !plan.instances.contains_key(id) || taken.contains(id) {
            continue;
        }
        let cap = instance::cap(plan, dag, id, |s| records.get(s).map(|r| r.frontier));
        if r.frontier < cap {
            let order = (Reverse(dag.readers(id).len()), Reverse(groups.of[id]));
            roots.push((
                order,
                Root {
                    id: id.clone(),
                    frontier: r.frontier,
                    cap,
                    forced: None,
                },
            ));
        }
    }
    roots.sort_by(|a, b| (a.0, &a.1.id).cmp(&(b.0, &b.1.id)));
    Ok(roots.into_iter().map(|(_, r)| r).collect())
}

/// Follows dependency edges from all the starting instances. Each
/// instance is visited once even when many roots share a reader.
pub(crate) fn reachable<'a>(
    start: impl IntoIterator<Item = &'a InstanceId>,
    edges: impl Fn(&InstanceId) -> &'a [InstanceId],
) -> BTreeSet<&'a InstanceId> {
    let mut reach = BTreeSet::new();
    let mut next: Vec<_> = start.into_iter().collect();
    while let Some(id) = next.pop() {
        if reach.insert(id) {
            next.extend(edges(id));
        }
    }
    reach
}

/// What the memory keeps for sizing slices from one build pass to the
/// next.
#[derive(Default)]
pub(crate) struct Sizes {
    /// The extent of each source stream a root reads, as of the cursor,
    /// or `None` for one with no readings. Read once, then widened by each
    /// live pass's changes ([`Sizes::widen`]): its first and last can only
    /// be too wide and its count too high, which makes slices start early
    /// and end late, never miss a window.
    extents: BTreeMap<StreamId, Option<Extent>>,
    /// Each root's horizon, in buckets.
    horizons: BTreeMap<InstanceId, u32>,
}

impl Sizes {
    /// Takes a live pass's source changes after the cursor: each changed
    /// stream's `(keys, times)`.
    pub fn widen(&mut self, changed: &BTreeMap<StreamId, (u64, crate::geometry::IntervalSet)>) {
        for (stream, (keys, times)) in changed {
            let Some(known) = self.extents.get_mut(stream) else {
                continue;
            };
            let Some(hull) = times.hull() else {
                continue;
            };
            let last = hull.end.saturating_sub(1);
            *known = Some(match known.take() {
                Some(e) => Extent {
                    stream: *stream,
                    count: e.count + keys,
                    first: e.first.min(hull.start),
                    last: e.last.max(last),
                },
                None => Extent {
                    stream: *stream,
                    count: *keys,
                    first: hull.start,
                    last,
                },
            });
        }
    }

    /// Forgets the horizon of an instance that no longer builds.
    pub fn forget(&mut self, id: &InstanceId) {
        self.horizons.remove(id);
    }
}

/// A binding a root reads.
struct Input {
    stream: StreamId,
    role: Role,
    span: Interval,
    derived: bool,
}

/// What sizing reads and works with.
pub(crate) struct Planner<'a> {
    /// The pass's store: sources at the cursor, derived at the published
    /// epoch.
    pub store: &'a dyn Store,
    /// The cursor `G`, the epoch reads are made at.
    pub epoch: Epoch,
    pub plan: &'a Active,
    /// Every stream, looked up by name.
    pub streams: &'a crate::series::Streams,
    pub settings: &'a Settings,
    /// How many runs the executor makes at once.
    pub parallelism: usize,
}

/// One root's slice, sized: the slice, the input rows it is expected to
/// read, and the root's next horizon.
struct Sized {
    slice: Slice,
    rows: u64,
    horizon: u32,
}

impl Planner<'_> {
    /// The slices of the roots a pass builds, taken from `roots` in order
    /// until half of [`Settings::pass_rows`] is planned. The first root
    /// always gets one. A root for forced anchors gets the chunk of them
    /// from its first that the same sizing allows, in the second map,
    /// instead of a slice.
    pub fn plan(
        &self,
        roots: &[Root],
        sizes: &mut Sizes,
    ) -> Result<(
        BTreeMap<InstanceId, Slice>,
        BTreeMap<InstanceId, IntervalSet>,
    )> {
        let parallelism = self.parallelism.clamp(1, 16);
        let half = (self.settings.pass_rows / 2).max(1) as u64;
        let share = (half / parallelism as u64).max(1);
        let mut chosen = BTreeMap::new();
        let mut chunks = BTreeMap::new();
        let mut planned = 0u64;
        let mut next = 0;
        let mut batch = 4 * parallelism;
        let most = most_roots(self.settings, batch);
        for _ in 0..ROUNDS {
            if next >= roots.len() || planned >= half || next >= most {
                break;
            }
            let take = &roots[next..(next + batch).min(roots.len()).min(most)];
            next += take.len();
            batch *= 4;
            let inputs: Vec<Vec<Input>> = take
                .iter()
                .map(|r| self.inputs(&r.id))
                .collect::<Result<_>>()?;
            self.learn(take, &inputs, sizes)?;
            let horizons: Vec<u32> = take
                .iter()
                .map(|r| sizes.horizons.get(&r.id).copied().unwrap_or(HORIZON))
                .collect();
            let sized = take
                .par_iter()
                .zip(&inputs)
                .zip(&horizons)
                .map(|((root, inputs), &horizon)| self.size(root, inputs, &*sizes, horizon, share))
                .collect::<Result<Vec<Sized>>>()?;
            for (root, s) in take.iter().zip(sized) {
                if planned >= half && !(chosen.is_empty() && chunks.is_empty()) {
                    break;
                }
                planned += s.rows;
                sizes.horizons.insert(root.id.clone(), s.horizon);
                match &root.forced {
                    // The forced anchors up to where the sizing stopped:
                    // all of them when the rest fits, else at least one
                    // bucket's. The rows between two forced ranges are
                    // counted, never read, so a gap ends a chunk early.
                    Some(forced) => {
                        let end = s.slice.end.max(root.frontier.saturating_add(1));
                        let upto = Interval::new(UNBOUNDED_START, end);
                        chunks.insert(root.id.clone(), forced.intersect(&upto.into()));
                    }
                    None => {
                        chosen.insert(root.id.clone(), s.slice);
                    }
                }
            }
        }
        Ok((chosen, chunks))
    }

    /// The bindings `id` reads.
    fn inputs(&self, id: &InstanceId) -> Result<Vec<Input>> {
        let template = &self.plan.templates[&id.template];
        self.plan
            .bindings_of(id)
            .map(|b| {
                let stream = self
                    .streams
                    .id(&b.stream)
                    .ok_or_else(|| Error::Invalid(format!("no stream {:?}", b.stream)))?;
                Ok(Input {
                    stream,
                    role: template.roles[&b.role].role(),
                    span: b.span,
                    derived: self.streams.kind(stream) == Some(StreamKind::Derived),
                })
            })
            .collect()
    }

    /// Reads the extent of every source stream `roots` read that the
    /// memory does not know yet, in one query.
    fn learn(&self, roots: &[Root], inputs: &[Vec<Input>], sizes: &mut Sizes) -> Result<()> {
        let missing: BTreeSet<StreamId> = roots
            .iter()
            .zip(inputs)
            .flat_map(|(_, inputs)| inputs.iter())
            .filter(|i| !i.derived && !sizes.extents.contains_key(&i.stream))
            .map(|i| i.stream)
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let streams: Vec<StreamId> = missing.iter().copied().collect();
        let found = self
            .store
            .extent(self.epoch, Some(&streams), Interval::ALL, None)?;
        for s in streams {
            sizes.extents.insert(s, None);
        }
        for e in found {
            sizes.extents.insert(e.stream, Some(e));
        }
        Ok(())
    }

    /// The extents of `inputs` from `from` on: the memory's for source
    /// streams, read now for derived ones, which build passes move.
    fn extents(&self, inputs: &[Input], sizes: &Sizes, from: Time) -> Result<Vec<Option<Extent>>> {
        let derived: Vec<StreamId> = inputs
            .iter()
            .filter(|i| i.derived)
            .map(|i| i.stream)
            .collect();
        let mut read: BTreeMap<StreamId, Extent> = BTreeMap::new();
        if !derived.is_empty() {
            let found = self.store.extent(
                self.epoch,
                Some(&derived),
                Interval::new(from, UNBOUNDED_END),
                None,
            )?;
            read.extend(found.into_iter().map(|e| (e.stream, e)));
        }
        Ok(inputs
            .iter()
            .map(|i| match i.derived {
                true => read.get(&i.stream).copied(),
                false => sizes.extents.get(&i.stream).copied().flatten(),
            })
            .collect())
    }

    /// Sizes `root`'s slice to `share` input rows.
    ///
    /// Its windows can exist only between the readers of its first and
    /// last driving readings, and only in its active interval, so the
    /// slice starts no earlier than the first's or `active_from` and ends,
    /// when the rest fits, at the last's or `active_until`. A bounded
    /// instance over years of readings thus counts and reads only from its
    /// bounds' start (`docs/windows.md`, "Activity bounds"). When the rest
    /// does not fit, the rows past the start are counted in buckets over
    /// the root's horizon, and the slice takes whole buckets while they
    /// fit, and at least one.
    fn size(
        &self,
        root: &Root,
        inputs: &[Input],
        sizes: &Sizes,
        horizon: u32,
        share: u64,
    ) -> Result<Sized> {
        let window = self.plan.templates[&root.id.template].window;
        let active = self.plan.instances[&root.id].active;
        let f = root.frontier;
        let from = inputs
            .iter()
            .map(|i| reads_from(&window, &i.role, f.max(active.start)))
            .min()
            .unwrap_or(f);
        let extents = self.extents(inputs, sizes, from)?;
        let (mut first, mut last) = (None::<Time>, None::<Time>);
        let mut rows = 0u64;
        for (i, e) in inputs.iter().zip(&extents) {
            let Some(e) = e else { continue };
            rows += e.count;
            if !i.role.driving {
                continue;
            }
            let readings = Interval::new(e.first, e.last.saturating_add(1)).intersect(&i.span);
            if readings.is_empty() {
                continue;
            }
            let earliest = window
                .readers(&i.role, Interval::point(readings.start))
                .start;
            let latest = window
                .readers(&i.role, Interval::new(readings.end - 1, readings.end))
                .end;
            first = Some(first.map_or(earliest, |x| x.min(earliest)));
            last = Some(last.map_or(latest, |x| x.max(latest)));
        }
        let end = root.cap;
        let (Some(first), Some(last)) = (first, last) else {
            // No window can exist from the frontier on.
            return Ok(Sized {
                slice: Slice {
                    start: f,
                    stop: f,
                    end,
                },
                rows: 0,
                horizon,
            });
        };
        let start = first.max(active.start).clamp(f, end);
        let stop = last.min(active.end).clamp(start, end);
        if rows <= share {
            return Ok(Sized {
                slice: Slice { start, stop, end },
                rows,
                horizon,
            });
        }
        // Count from the start, bucket by bucket.
        let width = self.width(&window);
        let streams: Vec<StreamId> = inputs
            .iter()
            .map(|i| i.stream)
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let from = floor(start, width);
        let to = (i128::from(from) + i128::from(horizon) * i128::from(width))
            .min(i128::from(UNBOUNDED_END)) as Time;
        let counts = self
            .store
            .counts(self.epoch, &streams, Interval::new(from, to), width)?;
        let mut buckets: BTreeMap<Time, u64> = BTreeMap::new();
        for c in counts {
            *buckets.entry(c.start).or_default() += c.rows;
        }
        let mut taken = 0u64;
        let mut until = None;
        for (&bucket, &n) in &buckets {
            if until.is_some() && taken + n > share {
                break;
            }
            taken += n;
            until = Some(bucket.saturating_add(width));
        }
        let (stop_at, horizon) = match until {
            Some(until) if until <= *buckets.keys().last().expect("a bucket") => (until, horizon),
            // The horizon holds no reading: the slice runs on to the
            // bucket of the next one, or to the stop when none is left. A
            // horizon step at a time, a gap of years in a stream whose
            // role reaches back without limit (a `latest` role counts
            // every reading before the frontier) would take thousands of
            // passes that read nothing.
            None => {
                let next = self
                    .store
                    .extent(
                        self.epoch,
                        Some(&streams),
                        Interval::new(to, UNBOUNDED_END),
                        None,
                    )?
                    .into_iter()
                    .map(|e| e.first)
                    .min();
                let at = next.map_or(stop, |t| floor(t, width).max(to));
                (at, horizon.saturating_mul(4).min(MOST_HORIZON))
            }
            // Everything counted fits: the rest of the horizon is taken,
            // and the next count looks four times as far.
            _ => (to, horizon.saturating_mul(4).min(MOST_HORIZON)),
        };
        if stop_at >= stop {
            return Ok(Sized {
                slice: Slice { start, stop, end },
                rows: taken,
                horizon,
            });
        }
        let stop_at = stop_at.max(start.saturating_add(1)).min(end);
        Ok(Sized {
            slice: Slice {
                start,
                stop: stop_at,
                end: stop_at,
            },
            rows: taken,
            horizon,
        })
    }

    /// The width of the buckets rows are counted in for `window`.
    fn width(&self, window: &Window) -> i64 {
        width(window, self.settings.build_bucket)
    }
}

/// The width of the buckets rows are counted in for `window`: `bucket`
/// ([`Settings::build_bucket`]), a whole number of anchor steps on a grid.
pub(crate) fn width(window: &Window, bucket: i64) -> i64 {
    let bucket = bucket.max(1);
    match window.anchors() {
        Anchors::Grid { step, .. } => step.saturating_mul((bucket / step).max(1)),
        Anchors::Instant => bucket,
    }
}

/// The first time a window at `t` or later reads through `role`.
fn reads_from(window: &Window, role: &Role, t: Time) -> Time {
    match t > UNBOUNDED_START {
        true => window.reads(role, t).start,
        false => UNBOUNDED_START,
    }
}

/// `t` rounded down to a multiple of `width`.
pub(crate) fn floor(t: Time, width: i64) -> Time {
    (i128::from(t).div_euclid(i128::from(width)) * i128::from(width))
        .max(i128::from(UNBOUNDED_START)) as Time
}
