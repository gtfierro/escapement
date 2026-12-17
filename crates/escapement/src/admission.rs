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
    Catalog, Entry, Key, Module, Request, RequestId, Store, StreamId, StreamKind, plan_streams,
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
    /// Output names still owned after all pending activations.
    outputs: BTreeSet<String>,
    /// Every stream name a request has settled, with its kind.
    kinds: BTreeMap<String, StreamKind>,
    /// The instances of the plan the last accepted activation activates,
    /// or of the published one: all a retry is checked against. Only the
    /// ids are kept, read through [`Store::active`], which shares the
    /// store's plan rather than copying it.
    instances: BTreeSet<InstanceId>,
}

impl Book {
    /// What the store's streams, its published plan and its pending
    /// requests settle.
    fn load(store: &dyn Store) -> Result<Self> {
        let active = store.active(store.published()?)?;
        let mut book = Self {
            outputs: active
                .outputs()
                .map(|(name, _, _)| name.to_owned())
                .collect(),
            kinds: store
                .streams()?
                .list()
                .into_iter()
                .map(|s| (s.name, s.kind))
                .collect(),
            instances: active.instances.keys().cloned().collect(),
        };
        for (seq, request) in store.pending(store.applied()?, usize::MAX)? {
            // Accepted requests passed these checks; module bytes were
            // stored with them.
            book.settle(store, false, &request, &[])
                .map_err(|e| Error::Fault(format!("pending request {seq}: {e}")))?;
        }
        Ok(book)
    }

    /// Settles what `request` names, or says why it would fail and settles
    /// nothing. The modules to store with it.
    fn settle(
        &mut self,
        store: &dyn Store,
        loads_modules: bool,
        request: &Request,
        given: &[Module],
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
                // Only successful activations release ownership. A write
                // queued immediately behind one may claim a released name.
                if store.retires_outputs() {
                    let outputs = plan.outputs().map(|(name, _, _)| name.to_owned()).collect();
                    for name in self.outputs.difference(&outputs) {
                        self.kinds.remove(name);
                    }
                    self.outputs = outputs;
                }
                for s in new {
                    self.kinds.insert(s.name, s.kind);
                }
                self.instances = plan.instances.keys().cloned().collect();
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
            Request::Catalog { plan: None, .. } => Ok(Vec::new()),
        }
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
    /// What `store` settled.
    pub fn open(store: &dyn Store) -> Result<Self> {
        Ok(Self {
            queue: Mutex::new(Queue::default()),
            answered: Condvar::new(),
            book: Mutex::new(Some(Book::load(store)?)),
        })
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
                    *slot = Some(Book::load(store)?);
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
            match book.settle(store, loads, w.entry.request(), &w.modules) {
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
