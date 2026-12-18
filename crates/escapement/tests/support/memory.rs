//! The reference store: every version of every key in an ordered map.

use escapement::geometry::{Interval, IntervalSet};
use escapement::plan::{InstanceId, Plan, compare};
use escapement::series::batch::{EdgeRow, Extent, Reading, Version};
use escapement::series::{
    Catalog, Dated, Edge, End, Entry, Epoch, EpochRecord, Error, Key, Module, PlanHistory,
    Publication, Recomputations, Record, RecordChanges, Records, Request, RequestId, Result,
    Sequence, Store, StreamId, StreamInfo, Streams, Value, Values, altering, changed_buckets,
    changed_from_touched, check_append, check_evaluated, check_plan, check_plan_read,
    check_plan_versions, check_prune, check_publish, check_read, check_records, check_span,
    check_through, check_versions, epoch_of,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

#[derive(Clone, Debug)]
struct Held {
    value: Value,
    since: Epoch,
    until: Option<Epoch>,
}

impl Held {
    fn current_at(&self, epoch: Epoch) -> bool {
        self.since <= epoch && self.until.is_none_or(|u| u > epoch)
    }
}

#[derive(Debug, Default)]
struct Inner {
    published: Epoch,
    retention: Epoch,
    /// The cursor `G`.
    evaluated: Epoch,
    streams: BTreeMap<StreamId, StreamInfo>,
    /// Exclusive ends, independent of the public name index.
    ended: BTreeMap<StreamId, Epoch>,
    /// The same streams, as [`Store::streams`] shares them.
    index: Arc<Streams>,
    /// Each key's versions, oldest first.
    versions: BTreeMap<Key, Vec<Held>>,
    plan: PlanHistory,
    /// Each instance's records, oldest first.
    records: BTreeMap<InstanceId, Vec<Dated<Record>>>,
    /// Recomputation rows, as the last epoch that wrote each left it.
    forced: Recomputations,
    log: Log,
}

#[derive(Debug, Default)]
struct Log {
    accepted: Sequence,
    applied: Sequence,
    /// Each request whose identity is kept, and its request until applied.
    requests: BTreeMap<Sequence, Logged>,
    /// Every epoch's record, in order.
    epochs: Vec<EpochRecord>,
    modules: BTreeMap<(String, String), Module>,
    catalogs: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug)]
struct Logged {
    grouped: bool,
    id: RequestId,
    digest: String,
    request: Option<Request>,
}

impl Inner {
    fn plan_at(&self, epoch: Epoch) -> Result<Plan> {
        Plan::from_rows(&self.plan.at(epoch))
            .map_err(|e| Error::Invalid(format!("stored plan: {e}")))
    }

    fn value_at(&self, key: &Key, epoch: Epoch) -> Option<&Value> {
        self.versions
            .get(key)?
            .iter()
            .find(|h| h.current_at(epoch))
            .map(|h| &h.value)
    }

    fn readings(&self, epoch: Epoch, stream: StreamId, interval: Interval) -> Vec<Reading> {
        if interval.is_empty() || self.ended.get(&stream).is_some_and(|end| *end <= epoch) {
            return Vec::new();
        }
        self.versions
            .range(Key::new(stream, interval.start)..Key::new(stream, interval.end))
            .filter_map(|(key, held)| {
                let h = held.iter().find(|h| h.current_at(epoch))?;
                Some(Reading {
                    stream: key.stream,
                    time: key.time,
                    value: h.value.clone(),
                })
            })
            .collect()
    }

    fn records_at(&self, epoch: Epoch) -> Records {
        self.records
            .iter()
            .filter_map(|(id, held)| {
                let r = held
                    .iter()
                    .find(|r| r.since <= epoch && r.until.is_none_or(|u| u > epoch))?;
                Some((id.clone(), r.row.clone()))
            })
            .collect()
    }

    fn all_streams(&self) -> BTreeSet<StreamId> {
        self.versions.keys().map(|k| k.stream).collect()
    }
}

/// The reference implementation of [`Store`]. Written to be obviously right,
/// not fast; it holds every version in memory and saves nothing.
#[derive(Debug, Default)]
pub struct MemoryStore {
    inner: RwLock<Inner>,
}

impl MemoryStore {
    /// An empty store, at epoch 0.
    pub fn new() -> Self {
        Self::default()
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Every plan row the store has held, with its epochs.
    pub fn plan_history(&self) -> PlanHistory {
        self.read().plan.clone()
    }

    fn checked(&self, epoch: Epoch) -> Result<std::sync::RwLockReadGuard<'_, Inner>> {
        let inner = self.read();
        check_read(epoch, inner.published, inner.retention)?;
        Ok(inner)
    }
}

impl Store for MemoryStore {
    fn retires_outputs(&self) -> bool {
        true
    }

    fn published(&self) -> Result<Epoch> {
        Ok(self.read().published)
    }

    fn evaluated(&self) -> Result<Epoch> {
        Ok(self.read().evaluated)
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.read().retention)
    }

    fn streams(&self) -> Result<Arc<Streams>> {
        Ok(Arc::clone(&self.read().index))
    }

    fn range(
        &self,
        epoch: Epoch,
        requests: &[(StreamId, Interval)],
        values: Option<Values>,
    ) -> Result<Vec<Reading>> {
        let inner = self.checked(epoch)?;
        let mut rows: BTreeMap<Key, Value> = BTreeMap::new();
        for &(stream, interval) in requests {
            for r in inner
                .readings(epoch, stream, interval)
                .into_iter()
                .filter(|r| Values::admit(values, &r.value))
            {
                rows.insert(r.key(), r.value);
            }
        }
        Ok(rows.into_iter().map(|(k, v)| Reading::new(k, v)).collect())
    }

    fn edges(
        &self,
        epoch: Epoch,
        requests: &[Edge],
        values: Option<Values>,
    ) -> Result<Vec<EdgeRow>> {
        let inner = self.checked(epoch)?;
        let mut rows = Vec::new();
        for (i, edge) in requests.iter().enumerate() {
            let mut found: Vec<Reading> = inner
                .readings(epoch, edge.stream, edge.interval)
                .into_iter()
                .filter(|r| Values::admit(values, &r.value))
                .collect();
            if edge.end == End::Newest {
                found.reverse();
            }
            let request =
                u32::try_from(i).map_err(|_| Error::Invalid("too many requests".into()))?;
            rows.extend(
                found
                    .into_iter()
                    .take(usize::try_from(edge.limit).unwrap_or(usize::MAX))
                    .map(|reading| EdgeRow { request, reading }),
            );
        }
        Ok(rows)
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        values: Option<Values>,
    ) -> Result<Vec<Extent>> {
        let inner = self.checked(epoch)?;
        let streams: BTreeSet<StreamId> = match streams {
            Some(s) => s.iter().copied().collect(),
            None => inner.all_streams(),
        };
        Ok(streams
            .into_iter()
            .filter_map(|stream| {
                let found: Vec<Reading> = inner
                    .readings(epoch, stream, interval)
                    .into_iter()
                    .filter(|r| Values::admit(values, &r.value))
                    .collect();
                Some(Extent {
                    stream,
                    count: found.len() as u64,
                    first: found.first()?.time,
                    last: found.last()?.time,
                })
            })
            .collect())
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        let inner = self.read();
        check_span(after, through, inner.published, inner.retention)?;
        let touched = |e: Epoch| after < e && e <= through;
        Ok(streams
            .iter()
            .map(|&stream| {
                changed_from_touched(
                    inner
                        .versions
                        .range(Key::new(stream, i64::MIN)..=Key::new(stream, i64::MAX))
                        .filter(|(_, held)| {
                            held.iter()
                                .any(|h| touched(h.since) || h.until.is_some_and(touched))
                        })
                        .map(|(k, _)| k.time),
                )
            })
            .collect())
    }

    fn changed_since(
        &self,
        after: Epoch,
        through: Epoch,
    ) -> Result<BTreeMap<StreamId, (u64, IntervalSet)>> {
        let inner = self.read();
        check_span(after, through, inner.published, inner.retention)?;
        let touched = |e: Epoch| after < e && e <= through;
        let mut times: BTreeMap<StreamId, Vec<i64>> = BTreeMap::new();
        for (key, held) in &inner.versions {
            // Versions of this key are ordered by since. A replacement
            // ends one version exactly when the next starts. Count that
            // boundary once, but count both endpoints of a deletion gap.
            let mut previous = None;
            for h in held {
                for event in std::iter::once(h.since).chain(h.until) {
                    if touched(event) && previous != Some(event) {
                        times.entry(key.stream).or_default().push(key.time);
                    }
                    previous = Some(event);
                }
            }
        }
        Ok(times
            .into_iter()
            .map(|(stream, t)| (stream, (t.len() as u64, changed_buckets(&t))))
            .collect())
    }

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<Vec<Version>> {
        let inner = self.read();
        check_versions(through, after, inner.published, inner.retention)?;
        let wanted: Option<BTreeSet<StreamId>> = streams.map(|s| s.iter().copied().collect());
        let mut rows = Vec::new();
        for (key, held) in &inner.versions {
            if inner
                .ended
                .get(&key.stream)
                .is_some_and(|end| *end <= through)
                || !interval.contains(key.time)
                || wanted.as_ref().is_some_and(|w| !w.contains(&key.stream))
            {
                continue;
            }
            for h in held {
                if h.since > through {
                    continue;
                }
                let until = h.until.filter(|&u| u <= through);
                let fresh = match after {
                    None => true,
                    Some(a) => h.since > a || until.is_some_and(|u| u > a),
                };
                if fresh {
                    rows.push(Version {
                        stream: key.stream,
                        time: key.time,
                        value: h.value.clone(),
                        since: h.since,
                        until,
                    });
                }
            }
        }
        Ok(rows)
    }

    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        check_publish(epoch, inner.published, publication)?;
        let (streams, changes) = (publication.streams, publication.changes);
        // Check everything before changing anything.
        let mut ids: BTreeSet<StreamId> = inner.streams.keys().copied().collect();
        let live: Vec<_> = inner
            .streams
            .values()
            .filter(|s| !inner.ended.contains_key(&s.id))
            .collect();
        let mut names: BTreeSet<&str> = live.iter().map(|s| s.name.as_str()).collect();
        for s in streams {
            if !ids.insert(s.id) || !names.insert(&s.name) {
                return Err(Error::StreamExists {
                    id: s.id,
                    name: s.name.clone(),
                });
            }
        }
        let active = inner.plan_at(inner.published)?;
        let after = publication.plan.unwrap_or(&active);
        let outputs: BTreeSet<_> = after.outputs().map(|(name, _, _)| name).collect();
        let mut retired: Vec<_> = active
            .outputs()
            .filter(|(name, _, _)| !outputs.contains(name))
            .map(|(name, _, _)| inner.index.id(name).unwrap())
            .collect();
        // A retired source must be a current source that the plan after the
        // epoch does not bind.
        for id in publication.retiring {
            let current = inner
                .streams
                .get(id)
                .filter(|_| !inner.ended.contains_key(id) && !retired.contains(id));
            let Some(stream) = current else {
                return Err(Error::Conflict(format!("stream {id} is not current")));
            };
            if stream.kind != escapement::series::StreamKind::Source
                || after.bindings.iter().any(|b| b.stream == stream.name)
            {
                return Err(Error::Invalid(format!(
                    "stream {id} is not an unbound source"
                )));
            }
        }
        retired.extend_from_slice(publication.retiring);
        for (key, change) in changes.iter() {
            if !ids.contains(&key.stream)
                || inner.ended.contains_key(&key.stream)
                || retired.contains(&key.stream)
            {
                return Err(Error::UnknownStream(key.stream));
            }
            if let Some(value) = &change.after {
                value.check()?;
            }
            if inner.value_at(key, inner.published) != change.before.as_ref() {
                return Err(Error::Conflict(format!(
                    "stream {} at {} does not hold the value the changes expect",
                    key.stream, key.time
                )));
            }
        }
        let plan_rows = match publication.plan {
            Some(plan) => {
                let kinds: BTreeMap<&str, escapement::series::StreamKind> = live
                    .into_iter()
                    .chain(streams)
                    .map(|s| (s.name.as_str(), s.kind))
                    .collect();
                check_plan(plan, |name| kinds.get(name).copied())?;
                let c = compare(&active, plan);
                Some((c.ended, c.added))
            }
            None => None,
        };
        check_records(epoch, after, publication.records)?;
        // An activation ends the records of the instances it removes; the
        // publication's own changes then apply to what is left.
        let mut current = inner.records_at(inner.published);
        let mut records: RecordChanges = current
            .keys()
            .filter(|id| !after.instances.contains_key(*id))
            .map(|id| (id.clone(), None))
            .collect();
        current.retain(|id, _| after.instances.contains_key(id));
        records.extend(altering(&current, publication.records));
        let (applied, accepted) = (inner.log.applied, inner.log.accepted);
        let through = publication.through.unwrap_or(applied);
        check_through(through, applied, accepted)?;
        let evaluated = check_evaluated(epoch, inner.evaluated, publication)?;
        if let Some((ended, added)) = &plan_rows {
            inner.plan.apply(epoch, ended, added);
        }
        apply_records(&mut inner.records, epoch, &records);
        for (key, row) in publication.forced {
            inner.forced.insert(key.clone(), row.clone());
        }
        for s in streams {
            inner.streams.insert(s.id, s.clone());
        }
        inner.ended.extend(retired.iter().map(|id| (*id, epoch)));
        inner.index.publish(epoch, streams, &retired);
        for (key, change) in changes.iter() {
            let held = inner.versions.entry(*key).or_default();
            if let Some(current) = held.iter_mut().find(|h| h.until.is_none()) {
                current.until = Some(epoch);
            }
            if let Some(value) = &change.after {
                held.push(Held {
                    value: value.clone(),
                    since: epoch,
                    until: None,
                });
            }
        }
        for (_, logged) in inner.log.requests.range_mut(applied + 1..through + 1) {
            logged.request = None;
        }
        inner.log.applied = through;
        let record = EpochRecord::new(
            epoch,
            applied,
            through,
            publication.plan.is_some(),
            evaluated,
            publication.note,
        );
        inner.log.epochs.push(record);
        inner.published = epoch;
        inner.evaluated = evaluated;
        Ok(())
    }

    fn plan_versions(&self, through: Epoch, after: Option<Epoch>) -> Result<PlanHistory> {
        let inner = self.read();
        check_plan_versions(through, after, inner.published)?;
        Ok(inner.plan.seen(through, after))
    }

    fn plan(&self, epoch: Epoch) -> Result<Plan> {
        let inner = self.read();
        check_plan_read(epoch, inner.published)?;
        inner.plan_at(epoch)
    }

    fn maintenance(&self, epoch: Epoch) -> Result<Records> {
        let inner = self.read();
        check_plan_read(epoch, inner.published)?;
        Ok(inner.records_at(epoch))
    }

    fn recomputes(&self) -> bool {
        true
    }

    fn forced(&self) -> Result<Recomputations> {
        Ok(self
            .read()
            .forced
            .iter()
            .filter(|(_, row)| row.pending())
            .map(|(k, row)| (k.clone(), row.clone()))
            .collect())
    }

    fn recomputation(&self, sequence: Sequence) -> Result<Recomputations> {
        Ok(self
            .read()
            .forced
            .iter()
            .filter(|((seq, _), _)| *seq == sequence)
            .map(|(k, row)| (k.clone(), row.clone()))
            .collect())
    }

    fn recomputation_named(&self, id: &RequestId) -> Result<Option<Sequence>> {
        Ok(self
            .read()
            .forced
            .iter()
            .filter(|(_, row)| row.request == *id)
            .map(|((seq, _), _)| *seq)
            .max())
    }

    fn accepted(&self) -> Result<Sequence> {
        Ok(self.read().log.accepted)
    }

    fn applied(&self) -> Result<Sequence> {
        Ok(self.read().log.applied)
    }

    fn identities(&self, ids: &[RequestId]) -> Result<Vec<Option<(Sequence, String)>>> {
        let inner = self.read();
        Ok(ids
            .iter()
            .map(|id| {
                inner
                    .log
                    .requests
                    .iter()
                    .find(|(_, l)| l.id == *id)
                    .map(|(s, l)| (*s, l.digest.clone()))
            })
            .collect())
    }

    fn append(
        &self,
        entries: &[Entry],
        modules: &[Module],
        catalogs: &[Catalog],
        keep: u64,
    ) -> Result<Sequence> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let log = &mut inner.log;
        check_append(entries, |id| log.requests.values().any(|l| l.id == *id))?;
        for e in entries {
            log.accepted += 1;
            log.requests.insert(
                log.accepted,
                Logged {
                    id: e.id().clone(),
                    digest: e.digest().to_owned(),
                    request: Some(e.request().clone()),
                    grouped: e.kind() == "group",
                },
            );
        }
        for m in modules {
            log.modules
                .entry((m.module.clone(), m.digest.clone()))
                .or_insert_with(|| m.clone());
        }
        for c in catalogs {
            log.catalogs
                .entry(c.digest.clone())
                .or_insert_with(|| c.bytes.clone());
        }
        let (accepted, applied) = (log.accepted, log.applied);
        log.requests
            .retain(|&s, entry| entry.grouped || s > applied || accepted - s < keep);
        Ok(accepted)
    }

    fn acknowledge_group(&self, id: &RequestId, sequence: Sequence) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = inner
            .log
            .requests
            .get_mut(&sequence)
            .filter(|entry| entry.id == *id)
        {
            entry.grouped = false;
        }
        Ok(())
    }

    fn pending(&self, after: Sequence, limit: usize) -> Result<Vec<(Sequence, Request)>> {
        let inner = self.read();
        Ok(inner
            .log
            .requests
            .range(after.saturating_add(1)..)
            .filter_map(|(s, l)| Some((*s, l.request.clone()?)))
            .take(limit)
            .collect())
    }

    fn epochs(&self, after: Epoch, limit: usize) -> Result<Vec<EpochRecord>> {
        let inner = self.read();
        Ok(inner
            .log
            .epochs
            .iter()
            .filter(|r| r.epoch > after)
            .take(limit)
            .cloned()
            .collect())
    }

    fn applied_at(&self, epoch: Epoch) -> Result<Sequence> {
        let inner = self.read();
        check_plan_read(epoch, inner.published)?;
        Ok(inner
            .log
            .epochs
            .iter()
            .rev()
            .filter(|r| r.epoch <= epoch)
            .find_map(|r| r.requests.map(|(_, last)| last))
            .unwrap_or(0))
    }

    fn epochs_of(&self, sequences: &[Sequence]) -> Result<Vec<Option<Epoch>>> {
        let inner = self.read();
        Ok(sequences
            .iter()
            .map(|&s| epoch_of(&inner.log.epochs, s))
            .collect())
    }

    fn module(&self, module: &str, digest: &str) -> Result<Option<Module>> {
        Ok(self
            .read()
            .log
            .modules
            .get(&(module.to_owned(), digest.to_owned()))
            .cloned())
    }

    fn catalog(&self, digest: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.read().log.catalogs.get(digest).cloned())
    }

    fn prune(&self, before: Epoch) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        if !check_prune(before, inner.published, inner.retention)? {
            return Ok(());
        }
        for held in inner.versions.values_mut() {
            held.retain(|h| h.until.is_none_or(|u| u > before));
        }
        inner.versions.retain(|_, held| !held.is_empty());
        // A request's rows go together, once none has work remaining.
        let kept: BTreeSet<Sequence> = inner
            .forced
            .iter()
            .filter(|(_, row)| row.pending() || row.applied >= before)
            .map(|((seq, _), _)| *seq)
            .collect();
        inner.forced.retain(|(seq, _), _| kept.contains(seq));
        inner.retention = before;
        Ok(())
    }
}

/// Ends the current record of each instance `changes` alter and adds its new
/// one, at `epoch`.
fn apply_records(
    records: &mut BTreeMap<InstanceId, Vec<Dated<Record>>>,
    epoch: Epoch,
    changes: &RecordChanges,
) {
    for (id, change) in changes {
        let held = records.entry(id.clone()).or_default();
        if let Some(current) = held.iter_mut().find(|r| r.until.is_none()) {
            current.until = Some(epoch);
        }
        if let Some(record) = change {
            held.push(Dated {
                row: record.clone(),
                since: epoch,
                until: None,
            });
        }
    }
}
