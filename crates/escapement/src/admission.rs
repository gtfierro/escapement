//! Admission: every check that could make a request fail when applied,
//! then one append for a group of callers.
//!
//! Callers queue their requests. Whoever finds no admission running leads
//! one: it takes what is queued, up to the settings' limits, checks each
//! request in order against what the requests accepted before it settled,
//! appends those that pass in one transaction, and hands every caller its
//! answer. What a request settles (the kinds of the streams it names, the
//! instances of the plan it activates) is kept in a book, read again from
//! the store when an append fails.

use crate::plan::{InstanceId, Plan, sha256_hex};
use crate::series::{
    Catalog, Entry, Key, Module, Request, RequestId, Sequence, Store, StreamId, StreamKind,
    plan_streams,
};
use crate::{Error, Receipt, Result, Shared};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::{Condvar, Mutex, MutexGuard};

/// The admission queue, and what accepted requests settled.
pub(crate) struct Admission {
    queue: Mutex<Queue>,
    answered: Condvar,
    /// `None` after an append failed, until the next admission reads it
    /// from the store again.
    book: Mutex<Option<Book>>,
}

#[derive(Default)]
struct Queue {
    next: u64,
    waiting: VecDeque<Waiting>,
    leading: bool,
    answers: HashMap<u64, Result<Receipt>>,
}

struct Waiting {
    ticket: u64,
    entry: Entry,
    bytes: usize,
    modules: Vec<Module>,
    catalog: Option<Catalog>,
}

type Answers = Vec<(u64, Result<Receipt>)>;

/// What the requests accepted so far settled.
struct Book {
    /// Output names still owned after all pending activations, with the
    /// instance that owns each.
    outputs: BTreeMap<String, InstanceId>,
    /// Stream names the plan in force after all pending activations binds,
    /// with one instance that binds each, for messages.
    bound: BTreeMap<String, InstanceId>,
    /// Every stream name a request has settled, with its kind.
    kinds: BTreeMap<String, StreamKind>,
    /// Names whose lifetime a request ends, a retirement or an activation
    /// that releases an output, with that request's sequence. While the
    /// request is pending the name's published identity is already doomed,
    /// even if a later write recreates the name; once it is applied the
    /// published catalog says so itself. Entries for applied requests are
    /// dropped at each admission.
    ended: BTreeMap<String, Sequence>,
    /// The last request the driver had applied when this admission began.
    applied: Sequence,
    /// The instances of the plan the last accepted activation activates,
    /// or of the published one: all a retry is checked against. Only the
    /// ids are kept, read through [`Store::active`], which shares the
    /// store's plan rather than copying it.
    instances: BTreeSet<InstanceId>,
    /// The templates of that plan: all a pause or resume is checked
    /// against.
    templates: BTreeSet<String>,
}

/// The owner of each output of `plan`, and one instance binding each stream.
fn uses(plan: &Plan) -> (BTreeMap<String, InstanceId>, BTreeMap<String, InstanceId>) {
    let outputs = plan
        .outputs()
        .map(|(name, id, _)| (name.to_owned(), id.clone()))
        .collect();
    let mut bound = BTreeMap::new();
    for b in &plan.bindings {
        bound
            .entry(b.stream.clone())
            .or_insert_with(|| b.instance.clone());
    }
    (outputs, bound)
}

impl Book {
    /// What the store's streams, its published plan and its pending
    /// requests settle, and those requests with the rows each holds.
    fn load(store: &dyn Store) -> Result<(Self, VecDeque<(Sequence, usize)>)> {
        let active = store.active(store.published()?)?;
        let (outputs, bound) = uses(active.plan());
        let mut book = Self {
            outputs,
            bound,
            kinds: store
                .streams()?
                .list()
                .into_iter()
                .map(|s| (s.name, s.kind))
                .collect(),
            ended: BTreeMap::new(),
            applied: store.applied()?,
            instances: active.instances.keys().cloned().collect(),
            templates: active.templates.keys().cloned().collect(),
        };
        let mut waiting = VecDeque::new();
        for (seq, request) in store.pending(book.applied, usize::MAX)? {
            waiting.push_back((seq, rows_of(&request)));
            // Accepted requests passed these checks; module bytes were
            // stored with them.
            book.settle(store, false, &request, &[], seq)
                .map_err(|e| Error::Fault(format!("pending request {seq}: {e}")))?;
        }
        Ok((book, waiting))
    }

    /// Settles what `request`, appended as `seq`, names, or says why it
    /// would fail and settles nothing. The modules to store with it.
    fn settle(
        &mut self,
        store: &dyn Store,
        loads_modules: bool,
        request: &Request,
        given: &[Module],
        seq: Sequence,
    ) -> std::result::Result<Vec<Module>, String> {
        match request {
            Request::Write { rows, .. } => {
                for stream in request.streams_written() {
                    if self.kinds.get(stream) == Some(&StreamKind::Derived) {
                        return Err(format!(
                            "{stream:?} is a derived stream: only its instance writes it"
                        ));
                    }
                }
                if let Some(row) = rows.iter().find(|r| !Key::valid_time(r.time)) {
                    return Err(format!(
                        "a row of {:?} is at an unbounded end, {}",
                        row.stream, row.time
                    ));
                }
                // Puts create source streams; deletes never create one.
                for row in rows.iter().filter(|r| r.value.is_some()) {
                    if !self.kinds.contains_key(&row.stream) {
                        self.kinds.insert(row.stream.clone(), StreamKind::Source);
                    }
                }
                Ok(Vec::new())
            }
            Request::Activate(plan)
            | Request::Catalog {
                plan: Some(plan), ..
            } => {
                crate::series::check_bounds(store, plan).map_err(|e| e.to_string())?;
                // Ids do not matter to the check: only names and kinds.
                let known = |name: &str| self.kinds.get(name).copied();
                let new = plan_streams(plan, known, StreamId(1)).map_err(|e| e.to_string())?;
                let modules = if loads_modules {
                    modules_of(store, plan, given)?
                } else {
                    Vec::new()
                };
                let (outputs, bound) = uses(plan);
                // Only successful activations release ownership. A write
                // queued immediately behind one may claim a released name.
                if store.retires_outputs() {
                    for name in self.outputs.keys().filter(|n| !outputs.contains_key(*n)) {
                        self.kinds.remove(name);
                        self.ended.insert(name.clone(), seq);
                    }
                }
                self.outputs = outputs;
                self.bound = bound;
                for s in new {
                    self.kinds.insert(s.name, s.kind);
                }
                self.instances = plan.instances.keys().cloned().collect();
                self.templates = plan.templates.keys().cloned().collect();
                Ok(modules)
            }
            Request::Retry(instances) => {
                if let Some(id) = instances.iter().find(|id| !self.instances.contains(*id)) {
                    return Err(format!(
                        "{id} is not an instance of the plan it would be retried under"
                    ));
                }
                Ok(Vec::new())
            }
            Request::Recompute {
                instances, ranges, ..
            } => {
                if !store.recomputes() {
                    return Err("this store cannot recompute instances".into());
                }
                if instances.is_empty() {
                    return Err("a recomputation names at least one instance".into());
                }
                if let Some(id) = instances.iter().find(|id| !self.instances.contains(*id)) {
                    return Err(format!(
                        "{id} is not an instance of the plan it would be recomputed under"
                    ));
                }
                if let Some(ranges) = ranges {
                    crate::recompute::check_ranges(ranges)?;
                }
                Ok(Vec::new())
            }
            Request::Pause(template) | Request::Resume(template) => {
                if !store.pauses_templates() {
                    return Err("this store cannot pause templates".into());
                }
                if !self.templates.contains(template) {
                    return Err(format!(
                        "{template:?} is not a template of the plan it would be paused or \
                         resumed under"
                    ));
                }
                Ok(Vec::new())
            }
            Request::Catalog { plan: None, .. } => Ok(Vec::new()),
            Request::Retire(streams) => {
                self.check_retire(store, streams)?;
                for name in streams.keys() {
                    self.kinds.remove(name);
                    self.ended.insert(name.clone(), seq);
                }
                Ok(Vec::new())
            }
        }
    }

    /// Why retiring `streams` would fail, if it would: each must be a
    /// source that still has the identity named, and that no instance of
    /// the plan in force binds.
    ///
    /// The identity is checked against the published catalog, which no
    /// pending request can have changed for a name outside `ended`. The
    /// catalog is read after `applied`, so it is at least as new: a name
    /// whose ending request is applied by then shows its new state. A put
    /// pending for a name with no published stream creates a new stream
    /// whose identity no caller can know yet, so it cannot be retired until
    /// it publishes. This is what keeps a resent retirement, whose receipt
    /// has expired, from ending a later stream that reused the name.
    fn check_retire(
        &self,
        store: &dyn Store,
        streams: &BTreeMap<String, StreamId>,
    ) -> std::result::Result<(), String> {
        if !store.retires_outputs() {
            return Err("this store cannot retire streams".into());
        }
        if streams.is_empty() {
            return Err("a retirement names at least one stream".into());
        }
        let catalog = store.streams().map_err(|e| e.to_string())?;
        for (name, id) in streams {
            if let Some(owner) = self.outputs.get(name) {
                return Err(format!(
                    "{name:?} is an output of {owner}: change or remove that instance \
                     to retire it"
                ));
            }
            if let Some(user) = self.bound.get(name) {
                return Err(format!(
                    "{name:?} is bound by {user}: activate a plan without its bindings \
                     before retiring it"
                ));
            }
            let published = catalog.get(name);
            let doomed = self.ended.get(name).is_some_and(|&end| end > self.applied);
            if doomed || !self.kinds.contains_key(name) {
                return Err(format!(
                    "no current source {name:?} is stream {id}: it was retired, \
                     or never published"
                ));
            }
            match published {
                Some((current, StreamKind::Source)) if current == *id => {}
                Some((current, kind)) => {
                    return Err(format!(
                        "{name:?} is {} stream {current}, not stream {id}",
                        kind.as_str()
                    ));
                }
                None => {
                    return Err(format!(
                        "{name:?} has no published stream yet, so it is not stream {id}"
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The modules of `plan` to store: each must be given, with bytes of its
/// digest, or held by the store already.
fn modules_of(
    store: &dyn Store,
    plan: &Plan,
    given: &[Module],
) -> std::result::Result<Vec<Module>, String> {
    let mut out = Vec::new();
    for (module, digest) in named(plan) {
        if let Some(m) = given
            .iter()
            .find(|m| m.module == module && m.digest == digest)
        {
            if sha256_hex(&m.bytes) != digest {
                return Err(format!(
                    "the bytes given for {module} are not at digest {digest}"
                ));
            }
            out.push(m.clone());
        } else if store
            .module(module, digest)
            .map_err(|e| e.to_string())?
            .is_none()
        {
            return Err(format!(
                "the plan names {module} at digest {digest}, and its bytes are neither \
                 given nor stored"
            ));
        }
    }
    Ok(out)
}

/// The module versions `plan`'s functions name.
pub(crate) fn named(plan: &Plan) -> BTreeSet<(&str, &str)> {
    plan.templates
        .values()
        .map(|t| (t.function.module.as_str(), t.function.digest.as_str()))
        .collect()
}

/// The rows and range deletes a request holds.
fn rows_of(request: &Request) -> usize {
    match request {
        Request::Write { deletes, rows } => deletes.len() + rows.len(),
        _ => 0,
    }
}

/// `error` for every ticket of `tickets`.
fn fail(tickets: impl IntoIterator<Item = u64>, error: impl Fn() -> Error) -> Answers {
    tickets.into_iter().map(|t| (t, Err(error()))).collect()
}

fn reused(id: &RequestId) -> Error {
    Error::Refused(format!(
        "request {:?} from {:?} was accepted with another payload",
        id.id, id.source
    ))
}

impl Admission {
    /// What `store` settled, and the requests waiting in it with their rows.
    pub fn open(store: &dyn Store) -> Result<(Self, VecDeque<(Sequence, usize)>)> {
        let (book, waiting) = Book::load(store)?;
        let admission = Self {
            queue: Mutex::new(Queue::default()),
            answered: Condvar::new(),
            book: Mutex::new(Some(book)),
        };
        Ok((admission, waiting))
    }

    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Shared {
    /// Closes admission, or with `drain` false turns a closing drain into a
    /// stop.
    ///
    /// The book's lock is held by an admission from before it reads
    /// `closing` until its append has committed and `accepted` covers it.
    /// Taking the lock here waits out the admission running, so every
    /// request is on one side of the close: committed, counted in
    /// `accepted` and so drained, or refused by the next admission with
    /// [`Error::Closed`].
    pub(crate) fn stop_admitting(&self, drain: bool) {
        let _book = self
            .admission
            .book
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut state = self.state();
        state.closing = Some(state.closing.unwrap_or(true) && drain);
    }

    /// Admits `request` under `id`, with the module and catalog bytes an
    /// activation needs: its receipt once it is durable.
    pub fn submit(
        &self,
        id: RequestId,
        request: Request,
        modules: Vec<Module>,
        catalog: Option<Catalog>,
    ) -> Result<Receipt> {
        let settings = &self.settings;
        if let Request::Write { deletes, rows } = &request
            && deletes.len() + rows.len() > settings.max_request_rows
        {
            return Err(Error::Refused(format!(
                "a write of {} rows and deletes, and the most is {}",
                deletes.len() + rows.len(),
                settings.max_request_rows
            )));
        }
        // Apply the size limit and calculate the retry digest on the stored format.
        #[cfg(feature = "replay-profile")]
        let start = crate::profile::now();
        let entry = Entry::new(id, request).map_err(|e| Error::Refused(e.to_string()))?;
        #[cfg(feature = "replay-profile")]
        let encoded = crate::profile::now();
        let receipt = self.submit_entry(entry, modules, catalog)?;
        #[cfg(feature = "replay-profile")]
        if let Some(profile) = self.store.profile() {
            profile.record(("encode", receipt.sequence, start, encoded));
        }
        Ok(receipt)
    }

    /// Enforce the byte bounds and queue a request with its durable encoding.
    pub(crate) fn submit_entry(
        &self,
        entry: Entry,
        modules: Vec<Module>,
        catalog: Option<Catalog>,
    ) -> Result<Receipt> {
        let settings = &self.settings;
        let size = entry.payload().len();
        // Plans must be admitted whole. The admission
        // batch budget gives large requests their own transaction.
        if matches!(entry.request(), Request::Write { .. } | Request::Retry(_))
            && size > settings.max_request_bytes
        {
            return Err(Error::Refused(format!(
                "a request of {} bytes, and the most is {}",
                size, settings.max_request_bytes
            )));
        }
        let bytes = size
            + modules.iter().map(|m| m.bytes.len()).sum::<usize>()
            + catalog.as_ref().map_or(0, |c| c.bytes.len());
        let ticket = {
            let mut queue = self.admission.queue();
            let ticket = queue.next;
            queue.next += 1;
            queue.waiting.push_back(Waiting {
                ticket,
                entry,
                bytes,
                modules,
                catalog,
            });
            ticket
        };
        loop {
            let mut queue = self.admission.queue();
            if let Some(answer) = queue.answers.remove(&ticket) {
                return answer;
            }
            if queue.leading {
                drop(
                    self.admission
                        .answered
                        .wait(queue)
                        .unwrap_or_else(|e| e.into_inner()),
                );
                continue;
            }
            queue.leading = true;
            let mut group = Vec::new();
            let mut total = 0;
            while let Some(w) = queue.waiting.front() {
                let full = group.len() == settings.admission_requests
                    || (!group.is_empty() && total + w.bytes > settings.admission_bytes);
                if full {
                    break;
                }
                total += w.bytes;
                group.push(queue.waiting.pop_front().expect("a waiting request"));
            }
            drop(queue);
            let answers = self.admit(group);
            let mut queue = self.admission.queue();
            queue.answers.extend(answers);
            queue.leading = false;
            self.admission.answered.notify_all();
        }
    }

    /// Checks and appends `group`, in order.
    fn admit(&self, group: Vec<Waiting>) -> Answers {
        let store = &*self.store;
        // Closing takes the same lock before reading the accepted frontier.
        let mut slot = self
            .admission
            .book
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (closing, accepted, applied) = {
            let state = self.state();
            let s = &state.status;
            (state.closing.is_some(), s.accepted, s.applied)
        };
        let tickets = || group.iter().map(|w| w.ticket).collect::<Vec<_>>();
        if closing {
            return fail(tickets(), || Error::Closed);
        }
        let ids: Vec<RequestId> = group.iter().map(|w| w.entry.id().clone()).collect();
        // Only a leader takes the book, so it and `accepted` stay as read.
        let looked_up = store
            .identities(&ids)
            .map_err(Error::from)
            .and_then(|known| {
                if slot.is_none() {
                    // The append that failed may have committed. Take the
                    // requests waiting from the store as well.
                    let (book, waiting) = Book::load(store)?;
                    *slot = Some(book);
                    self.state().waiting = waiting;
                }
                Ok(known)
            });
        let known = match looked_up {
            Ok(known) => known,
            Err(e) => {
                let message = e.to_string();
                return fail(tickets(), || Error::Fault(message.clone()));
            }
        };
        let book = slot.as_mut().expect("loaded");
        book.applied = applied;
        book.ended.retain(|_, end| *end > applied);
        let mut answers = Answers::new();
        // Requests this group appends, by identity: their index in
        // `entries`.
        let mut fresh: BTreeMap<RequestId, usize> = BTreeMap::new();
        let mut entries: Vec<Entry> = Vec::new();
        let mut modules: Vec<Module> = Vec::new();
        let mut catalogs: Vec<Catalog> = Vec::new();
        let mut seen_catalogs: BTreeSet<String> = BTreeSet::new();
        // Tickets answered by the append: the index of their entry.
        let mut by_append: Vec<(u64, usize)> = Vec::new();
        for (w, known) in group.into_iter().zip(known) {
            if let Some((seq, digest)) = known {
                let answer = if digest == w.entry.digest() {
                    Ok(Receipt { sequence: seq })
                } else {
                    Err(reused(w.entry.id()))
                };
                answers.push((w.ticket, answer));
                continue;
            }
            if let Some(&index) = fresh.get(w.entry.id()) {
                if entries[index].digest() == w.entry.digest() {
                    by_append.push((w.ticket, index));
                } else {
                    answers.push((w.ticket, Err(reused(w.entry.id()))));
                }
                continue;
            }
            let pending = accepted - applied + entries.len() as u64;
            if pending >= self.settings.max_pending {
                answers.push((w.ticket, Err(Error::Capacity { pending })));
                continue;
            }
            let catalog_to_store = match w.catalog {
                Some(catalog) if !seen_catalogs.contains(&catalog.digest) => {
                    match store.catalog(&catalog.digest) {
                        Ok(None) => Some(catalog),
                        Ok(Some(_)) => None,
                        Err(error) => {
                            answers.push((w.ticket, Err(Error::from(error))));
                            continue;
                        }
                    }
                }
                _ => None,
            };
            let loads = self.executors.loads_modules;
            // The sequence the append gives this request if it is accepted.
            let seq = accepted + entries.len() as u64 + 1;
            match book.settle(store, loads, w.entry.request(), &w.modules, seq) {
                Ok(stored) => {
                    if let Some(catalog) = catalog_to_store {
                        seen_catalogs.insert(catalog.digest.clone());
                        catalogs.push(catalog);
                    }
                    modules.extend(stored);
                    fresh.insert(w.entry.id().clone(), entries.len());
                    by_append.push((w.ticket, entries.len()));
                    entries.push(w.entry);
                }
                Err(why) => answers.push((w.ticket, Err(Error::Refused(why)))),
            }
        }
        if entries.is_empty() {
            return answers;
        }
        match store.append(&entries, &modules, &catalogs, self.settings.identities) {
            Ok(last) => {
                #[cfg(feature = "replay-profile")]
                let durable = crate::profile::now();
                let first = last + 1 - entries.len() as u64;
                answers.extend(by_append.into_iter().map(|(ticket, index)| {
                    let sequence = first + index as u64;
                    (ticket, Ok(Receipt { sequence }))
                }));
                let mut state = self.state();
                state.status.accepted = state.status.accepted.max(last);
                let rows = entries.iter().map(|e| rows_of(e.request()));
                state.waiting.extend((first..).zip(rows));
                state.status.admissions += 1;
                // Timestamp the frontier while still holding state. The driver
                // can see this group as soon as we release the lock, even if
                // it was already awake before the notification below.
                #[cfg(feature = "replay-profile")]
                let visible = crate::profile::now();
                drop(state);
                self.changed.notify_all();
                #[cfg(feature = "replay-profile")]
                if let Some(profile) = store.profile() {
                    profile.record(("accepted", last, durable, visible));
                }
            }
            Err(e) => {
                // The book settled what was not appended: read it again.
                *slot = None;
                let message = e.to_string();
                answers.extend(fail(by_append.into_iter().map(|(t, _)| t), || {
                    Error::Fault(message.clone())
                }));
            }
        }
        answers
    }
}
