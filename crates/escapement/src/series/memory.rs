//! The reference store: every version of every key in an ordered map.

use crate::geometry::{Interval, IntervalSet};
use crate::plan::{BindingRow, InstanceId, InstanceRow, Plan, Rows, TemplateRow, compare};
use crate::series::batch::{
    EdgeRow, Extent, FeedRow, Reading, Version, edges_batch, extent_batch, feed_batch,
    readings_batch, versions_batch,
};
use crate::series::error::{Error, Result};
use crate::series::log::{
    Catalog, Entry, EpochRecord, Module, Request, RequestId, Sequence, check_append, check_through,
    epoch_of,
};
use crate::series::maintenance::{
    Record, RecordChanges, Records, Staging, check_records, check_stage, unstaged,
};
use crate::series::store::{
    Edge, End, FeedKey, Publication, Store, changed_from_touched, check_feed, check_plan,
    check_plan_read, check_plan_versions, check_prune, check_publish, check_read, check_versions,
};
use crate::series::types::{Epoch, Key, StreamId, StreamInfo, Value};
use arrow_array::RecordBatch;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::RwLock;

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

/// A row of a plan table, with the epochs it was active.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Dated<T> {
    /// The row.
    pub row: T,
    /// The epoch that added it.
    pub since: Epoch,
    /// The epoch that ended it, or `None` while it is active.
    pub until: Option<Epoch>,
}

/// Every row the three plan tables have held, with its epochs: what a
/// store's plan tables hold, since pruning removes none.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PlanHistory {
    /// Rows of `templates`.
    pub templates: Vec<Dated<TemplateRow>>,
    /// Rows of `instances`.
    pub instances: Vec<Dated<InstanceRow>>,
    /// Rows of `bindings`.
    pub bindings: Vec<Dated<BindingRow>>,
}

impl PlanHistory {
    /// Plan rows using the same JSON fields as a plan, with each row's
    /// `since` and `until` epochs added.
    pub fn json(&self) -> crate::series::plan::Json {
        use crate::series::log::{binding_row_json, instance_row_json, template_row_json};
        use crate::series::plan::Json;

        fn dated<T>(rows: &[Dated<T>], encode: fn(&T) -> Json) -> Json {
            rows.iter()
                .map(|dated| {
                    let mut row = encode(&dated.row);
                    row["since"] = Json::from(dated.since);
                    row["until"] = Json::from(dated.until);
                    row
                })
                .collect()
        }
        Json::Object(
            [
                (
                    "templates".into(),
                    dated(&self.templates, template_row_json),
                ),
                (
                    "instances".into(),
                    dated(&self.instances, instance_row_json),
                ),
                ("bindings".into(), dated(&self.bindings, binding_row_json)),
            ]
            .into_iter()
            .collect(),
        )
    }

    /// The same rows, each table sorted, for comparing histories.
    pub fn sorted(mut self) -> Self {
        self.templates.sort();
        self.instances.sort();
        self.bindings.sort();
        self
    }

    /// The rows active at `epoch`.
    pub fn at(&self, epoch: Epoch) -> Rows {
        fn current<T: Clone + Ord>(rows: &[Dated<T>], epoch: Epoch) -> BTreeSet<T> {
            rows.iter()
                .filter(|r| r.since <= epoch && r.until.is_none_or(|u| u > epoch))
                .map(|r| r.row.clone())
                .collect()
        }
        Rows {
            templates: current(&self.templates, epoch),
            instances: current(&self.instances, epoch),
            bindings: current(&self.bindings, epoch),
        }
    }

    /// The rows the snapshot at `through` can see, a row that ends after
    /// `through` with no `until`. With `after`, only the rows that began or
    /// ended in `(after, through]`: what [`Store::plan_versions`] returns.
    pub fn seen(&self, through: Epoch, after: Option<Epoch>) -> Self {
        fn seen<T: Clone>(
            rows: &[Dated<T>],
            through: Epoch,
            after: Option<Epoch>,
        ) -> Vec<Dated<T>> {
            rows.iter()
                .filter(|r| r.since <= through)
                .filter(|r| {
                    after.is_none_or(|a| {
                        r.since > a || r.until.is_some_and(|u| u > a && u <= through)
                    })
                })
                .map(|r| Dated {
                    row: r.row.clone(),
                    since: r.since,
                    until: r.until.filter(|u| *u <= through),
                })
                .collect()
        }
        Self {
            templates: seen(&self.templates, through, after),
            instances: seen(&self.instances, through, after),
            bindings: seen(&self.bindings, through, after),
        }
        .sorted()
    }

    /// Ends the active rows in `ended` and adds those in `added`, at `epoch`.
    pub fn apply(&mut self, epoch: Epoch, ended: &Rows, added: &Rows) {
        fn end<T: Ord>(rows: &mut [Dated<T>], ended: &BTreeSet<T>, epoch: Epoch) {
            for r in rows
                .iter_mut()
                .filter(|r| r.until.is_none() && ended.contains(&r.row))
            {
                r.until = Some(epoch);
            }
        }
        fn add<T: Clone>(rows: &mut Vec<Dated<T>>, added: &BTreeSet<T>, epoch: Epoch) {
            rows.extend(added.iter().map(|row| Dated {
                row: row.clone(),
                since: epoch,
                until: None,
            }));
        }
        end(&mut self.templates, &ended.templates, epoch);
        end(&mut self.instances, &ended.instances, epoch);
        end(&mut self.bindings, &ended.bindings, epoch);
        add(&mut self.templates, &added.templates, epoch);
        add(&mut self.instances, &added.instances, epoch);
        add(&mut self.bindings, &added.bindings, epoch);
    }
}

#[derive(Debug, Default)]
struct Inner {
    published: Epoch,
    retention: Epoch,
    streams: BTreeMap<StreamId, StreamInfo>,
    /// Each key's versions, oldest first.
    versions: BTreeMap<Key, Vec<Held>>,
    plan: PlanHistory,
    /// Each instance's records, oldest first.
    records: BTreeMap<InstanceId, Vec<Dated<Record>>>,
    /// Each staged refresh and its rows.
    staging: BTreeMap<InstanceId, (Staging, BTreeMap<Key, Value>)>,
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
        if interval.is_empty() {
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

    fn stream_id(&self, name: &str) -> Option<StreamId> {
        self.streams.values().find(|s| s.name == name).map(|s| s.id)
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
    fn published(&self) -> Result<Epoch> {
        Ok(self.read().published)
    }

    fn retention(&self) -> Result<Epoch> {
        Ok(self.read().retention)
    }

    fn streams(&self) -> Result<Vec<StreamInfo>> {
        Ok(self.read().streams.values().cloned().collect())
    }

    fn stream_ids(&self, names: &[&str]) -> Result<Vec<Option<StreamId>>> {
        let inner = self.read();
        Ok(names
            .iter()
            .map(|name| {
                inner
                    .streams
                    .values()
                    .find(|s| s.name == *name)
                    .map(|s| s.id)
            })
            .collect())
    }

    fn range(&self, epoch: Epoch, requests: &[(StreamId, Interval)]) -> Result<RecordBatch> {
        let inner = self.checked(epoch)?;
        let mut rows: BTreeMap<Key, Value> = BTreeMap::new();
        for &(stream, interval) in requests {
            for r in inner.readings(epoch, stream, interval) {
                rows.insert(r.key(), r.value);
            }
        }
        let rows: Vec<Reading> = rows.into_iter().map(|(k, v)| Reading::new(k, v)).collect();
        Ok(readings_batch(&rows))
    }

    fn edges(&self, epoch: Epoch, requests: &[Edge]) -> Result<RecordBatch> {
        let inner = self.checked(epoch)?;
        let mut rows = Vec::new();
        for (i, edge) in requests.iter().enumerate() {
            let mut found = inner.readings(epoch, edge.stream, edge.interval);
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
        Ok(edges_batch(&rows))
    }

    fn extent(
        &self,
        epoch: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
    ) -> Result<RecordBatch> {
        let inner = self.checked(epoch)?;
        let streams: BTreeSet<StreamId> = match streams {
            Some(s) => s.iter().copied().collect(),
            None => inner.all_streams(),
        };
        let rows: Vec<Extent> = streams
            .into_iter()
            .filter_map(|stream| {
                let found = inner.readings(epoch, stream, interval);
                Some(Extent {
                    stream,
                    count: found.len() as u64,
                    first: found.first()?.time,
                    last: found.last()?.time,
                })
            })
            .collect();
        Ok(extent_batch(&rows))
    }

    fn changed(
        &self,
        streams: &[StreamId],
        after: Epoch,
        through: Epoch,
    ) -> Result<Vec<IntervalSet>> {
        let inner = self.read();
        check_feed(after, through, inner.published, inner.retention)?;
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

    fn versions(
        &self,
        through: Epoch,
        streams: Option<&[StreamId]>,
        interval: Interval,
        after: Option<Epoch>,
    ) -> Result<RecordBatch> {
        let inner = self.read();
        check_versions(through, after, inner.published, inner.retention)?;
        let wanted: Option<BTreeSet<StreamId>> = streams.map(|s| s.iter().copied().collect());
        let mut rows = Vec::new();
        for (key, held) in &inner.versions {
            if !interval.contains(key.time)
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
        Ok(versions_batch(&rows))
    }

    fn feed(
        &self,
        after: Epoch,
        through: Epoch,
        from: Option<FeedKey>,
        skip: u64,
        limit: u64,
    ) -> Result<RecordBatch> {
        let inner = self.read();
        check_feed(after, through, inner.published, inner.retention)?;
        let within = |e: Epoch| after < e && e <= through;
        let mut rows = Vec::new();
        for (key, held) in &inner.versions {
            for h in held {
                let row = |epoch, began| FeedRow {
                    epoch,
                    stream: key.stream,
                    time: key.time,
                    value: h.value.clone(),
                    since: h.since,
                    began,
                };
                if within(h.since) {
                    rows.push(row(h.since, true));
                }
                if let Some(until) = h.until.filter(|&u| within(u)) {
                    rows.push(row(until, false));
                }
            }
        }
        rows.sort_by_key(FeedRow::key);
        let rows: Vec<FeedRow> = rows
            .into_iter()
            .filter(|r| from.is_none_or(|f| r.key() > f))
            .skip(usize::try_from(skip).unwrap_or(usize::MAX))
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .collect();
        Ok(feed_batch(&rows))
    }

    fn publish(&self, epoch: Epoch, publication: &Publication) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        check_publish(epoch, inner.published, publication)?;
        let (streams, changes) = (publication.streams, publication.changes);
        // Check everything before changing anything.
        let mut ids: BTreeSet<StreamId> = inner.streams.keys().copied().collect();
        let mut names: BTreeSet<&str> = inner.streams.values().map(|s| s.name.as_str()).collect();
        for s in streams {
            if !ids.insert(s.id) || !names.insert(&s.name) {
                return Err(Error::StreamExists {
                    id: s.id,
                    name: s.name.clone(),
                });
            }
        }
        for (key, change) in changes.iter() {
            if !ids.contains(&key.stream) {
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
        let active = inner.plan_at(inner.published)?;
        let plan_rows = match publication.plan {
            Some(plan) => {
                let kinds: BTreeMap<&str, crate::series::StreamKind> = inner
                    .streams
                    .values()
                    .chain(streams)
                    .map(|s| (s.name.as_str(), s.kind))
                    .collect();
                check_plan(plan, |name| kinds.get(name).copied())?;
                let c = compare(&active, plan);
                Some((c.ended, c.added))
            }
            None => None,
        };
        let after = publication.plan.unwrap_or(&active);
        let records = check_records(
            epoch,
            after,
            &inner.records_at(inner.published),
            publication.records,
        )?;
        let removed = unstaged(
            publication.applied,
            publication.plan,
            &inner.staging.keys().cloned().collect(),
        )?;
        let (applied, accepted) = (inner.log.applied, inner.log.accepted);
        let through = publication.through.unwrap_or(applied);
        check_through(through, applied, accepted)?;
        if let Some((ended, added)) = &plan_rows {
            inner.plan.apply(epoch, ended, added);
        }
        apply_records(&mut inner.records, epoch, &records);
        for id in &removed {
            inner.staging.remove(id);
        }
        for s in streams {
            inner.streams.insert(s.id, s.clone());
        }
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
            publication.note,
        );
        inner.log.epochs.push(record);
        inner.published = epoch;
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

    fn staging(&self) -> Result<BTreeMap<InstanceId, Staging>> {
        Ok(self
            .read()
            .staging
            .iter()
            .map(|(id, (staging, _))| (id.clone(), staging.clone()))
            .collect())
    }

    fn staged(&self, instance: &InstanceId) -> Result<RecordBatch> {
        let inner = self.read();
        let rows: Vec<Reading> = inner
            .staging
            .get(instance)
            .map(|(_, rows)| {
                rows.iter()
                    .map(|(k, v)| Reading::new(*k, v.clone()))
                    .collect()
            })
            .unwrap_or_default();
        Ok(readings_batch(&rows))
    }

    fn stage(&self, instance: &InstanceId, staging: &Staging, rows: &[Reading]) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        let plan = inner.plan_at(inner.published)?;
        check_stage(
            instance,
            staging,
            rows,
            &plan,
            inner.published,
            inner.staging.get(instance).map(|(s, _)| s),
            |name| inner.stream_id(name),
        )?;
        let entry = inner
            .staging
            .entry(instance.clone())
            .or_insert_with(|| (staging.clone(), BTreeMap::new()));
        entry.0 = staging.clone();
        for r in rows {
            entry.1.insert(r.key(), r.value.clone());
        }
        Ok(())
    }

    fn discard(&self, instance: &InstanceId) -> Result<()> {
        let mut inner = self.inner.write().unwrap_or_else(|e| e.into_inner());
        inner.staging.remove(instance);
        Ok(())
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
