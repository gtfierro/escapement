//! The engine's laws, on the memory store, DuckDB and PostgreSQL:
//!
//! - **Accepted means applied, and batching is invisible.** Requests from
//!   several writers at once, in epochs of any size, leave the source
//!   streams as applying them one at a time in log order would, and the
//!   derived streams as the oracle computes them from those.
//! - **Refreshes converge.** Once writes stop, the refresher brings every
//!   asynchronous instance up to date.
//! - **Recovery is exact.** Closing the engine without draining, and
//!   opening it again on the reopened store, at any point, ends where an
//!   engine that ran straight through does.
//! - **Pruning never answers wrongly.** Every epoch kept reads as it did
//!   when it was published; epochs before the retention point are refused;
//!   refreshes and records keep what they still read.

mod common;

use common::{
    Backend, Model, current, eventually, everything, request, runner, settings, sources_at, write,
};
use escapement_engine::{Engine, EpochRecord, Receipt, RequestId};
use escapement_plan::Plan;
use escapement_plan::testing::plans;
use escapement_repair::testing::{
    Flavor, Step, after, failing_steps, lift, prepare_with, refreshing_steps, step_writes, writes,
};
use escapement_series::{Request, Store};
use proptest::prelude::*;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const FLAVOR: Flavor = Flavor::ASYNCHRONOUS;

fn id(source: &str, n: usize) -> RequestId {
    RequestId::new(source, n.to_string())
}

/// The epochs' records, without when each committed.
fn records(engine: &Engine) -> Vec<EpochRecord> {
    let mut records = engine.epochs(0, usize::MAX).unwrap();
    for r in &mut records {
        if let Some(note) = &mut r.note {
            note.committed = 0;
        }
    }
    records
}

/// Each request was applied by exactly one epoch, in order and without
/// gaps.
fn applied_in_order(store: &dyn Store, records: &[EpochRecord]) -> Result<(), TestCaseError> {
    let mut next = 1;
    for r in records {
        if let Some((first, last)) = r.requests {
            prop_assert_eq!(first, next, "epoch {} starts a gap", r.epoch);
            next = last + 1;
        }
    }
    prop_assert_eq!(next, store.accepted().unwrap() + 1);
    Ok(())
}

/// How each epoch's requests were composed, from the kind of each request
/// by its sequence: an activation ends an epoch's requests and is the only
/// one, and the epoch says it activated; a refresh goes alone.
fn composed(records: &[EpochRecord], kinds: &BTreeMap<u64, &str>) -> Result<(), TestCaseError> {
    for r in records {
        let Some((first, last)) = r.requests else {
            prop_assert!(!r.activated, "epoch {} activated with no requests", r.epoch);
            continue;
        };
        let these: Vec<&str> = (first..=last).map(|s| kinds[&s]).collect();
        let activations = these.iter().filter(|k| **k == "activate").count();
        prop_assert!(activations <= 1, "epoch {}: {:?}", r.epoch, these);
        prop_assert_eq!(
            r.activated,
            activations == 1,
            "epoch {}: {:?}",
            r.epoch,
            these
        );
        if activations == 1 {
            prop_assert_eq!(these.last(), Some(&"activate"), "epoch {}", r.epoch);
        }
        if these.contains(&"refresh") {
            prop_assert_eq!(these.len(), 1, "epoch {}: {:?}", r.epoch, these);
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Many writers

/// A plan, then `requests` from `writers` at once, each sending every
/// `writers`th one, and resending its first.
fn many_writers(backend: &dyn Fn() -> Backend, cases: u32) {
    let strategy = (
        plans().prop_map(|p| prepare_with(p, FLAVOR)),
        prop::collection::vec(writes(6), 1..24),
        prop_oneof![Just(1usize), 1usize..4, Just(128)],
        1usize..5,
    );
    runner(cases)
        .run(&strategy, |(plan, batches, epoch_requests, writers)| {
            let backend = backend();
            let mut s = settings(false);
            s.epoch_requests = epoch_requests;
            let engine = Arc::new(backend.engine(s));
            let activated = engine
                .activate(RequestId::new("test", "plan"), plan.clone(), Vec::new())
                .unwrap();
            let requests: Vec<Request> = batches.iter().map(|w| request(w)).collect();
            let sent: Vec<Vec<(Receipt, usize)>> = std::thread::scope(|scope| {
                let handles: Vec<_> = (0..writers)
                    .map(|w| {
                        let (engine, requests) = (engine.clone(), &requests);
                        scope.spawn(move || {
                            let mine: Vec<usize> = (w..requests.len()).step_by(writers).collect();
                            let mut sent = Vec::new();
                            for &n in &mine {
                                let r = write(&engine, id("writer", n), requests[n].clone());
                                sent.push((r.unwrap(), n));
                            }
                            if let Some(&n) = mine.first() {
                                let again = write(&engine, id("writer", n), requests[n].clone());
                                assert_eq!(again.unwrap(), sent[0].0, "a resent request");
                            }
                            sent
                        })
                    })
                    .collect();
                handles.into_iter().map(|h| h.join().unwrap()).collect()
            });
            let mut sent: Vec<(Receipt, usize)> = sent.into_iter().flatten().collect();
            sent.sort();
            let last = sent.last().map_or(activated, |(r, _)| *r);
            engine
                .snapshot_after(last, Duration::from_secs(60))
                .unwrap();

            let store = backend.store();
            let converged = eventually(60, || {
                let status = engine.status();
                status.pending() == 0
                    && status.refreshing.is_none()
                    && store.maintenance(status.published).unwrap().is_empty()
            });
            let n = engine.status().published;
            prop_assert!(converged, "{}: no convergence by epoch {n}", backend.name);

            let mut model = Model::default();
            for (_, i) in &sent {
                model.apply(&requests[*i]);
            }
            model.0.retain(|_, s| !s.is_empty());
            prop_assert_eq!(sources_at(&*store, n), model, "{}: sources", backend.name);
            if let Err(e) = current(&*store, n) {
                prop_assert!(false, "{}: {}", backend.name, e);
            }
            for (receipt, _) in &sent {
                prop_assert!(engine.epochs_of(&[*receipt]).unwrap()[0].is_some());
            }
            applied_in_order(&*store, &records(&engine))?;
            Arc::into_inner(engine).unwrap().close(true).unwrap();
            Ok(())
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// Recovery

/// One action of a manual history.
#[derive(Clone, Debug)]
struct Action {
    step: Step,
    /// Epochs built after the step's requests are sent.
    epochs: usize,
    /// Whether the engine and store are closed and opened again after.
    reopen: bool,
}

fn actions(steps: impl Strategy<Value = Vec<Step>>) -> impl Strategy<Value = Vec<Action>> {
    steps.prop_flat_map(|steps| {
        let n = steps.len();
        (
            Just(steps),
            prop::collection::vec((0usize..3, prop::bool::weighted(0.3)), n),
        )
            .prop_map(|(steps, extra)| {
                steps
                    .into_iter()
                    .zip(extra)
                    .map(|(step, (epochs, reopen))| Action {
                        step,
                        epochs,
                        reopen,
                    })
                    .collect()
            })
    })
}

/// A manual engine running a history, which it can stop and resume.
struct Run {
    backend: Backend,
    engine: Option<Engine>,
    plan: Plan,
    sent: usize,
    /// The kind of each request accepted, by sequence.
    kinds: BTreeMap<u64, &'static str>,
}

impl Run {
    fn new(backend: Backend, plan: &Plan) -> Self {
        let engine = backend.engine(settings(true));
        let mut run = Self {
            backend,
            engine: Some(engine),
            plan: Plan::default(),
            sent: 0,
            kinds: BTreeMap::new(),
        };
        run.activate(plan.clone());
        run.engine().step().unwrap();
        run
    }

    fn engine(&self) -> &Engine {
        self.engine.as_ref().expect("open")
    }

    fn next_id(&mut self) -> RequestId {
        self.sent += 1;
        id("test", self.sent)
    }

    fn activate(&mut self, plan: Plan) {
        let id = self.next_id();
        let r = self
            .engine()
            .activate(id, plan.clone(), Vec::new())
            .unwrap();
        self.kinds.insert(r.sequence, "activate");
        self.plan = plan;
    }

    fn retry(&mut self, instances: std::collections::BTreeSet<escapement_plan::InstanceId>) {
        let id = self.next_id();
        let r = self.engine().retry(id, instances).unwrap();
        self.kinds.insert(r.sequence, "retry");
    }

    /// Sends what `step` asks for: its writes, then its plan, then its
    /// retries. A refresh step refreshes once instead.
    fn send(&mut self, step: &Step) {
        if let Step::Refresh(..) = step {
            self.refresh();
            return;
        }
        let (plan, retry) = after(&self.plan, step, FLAVOR);
        if !step_writes(step).is_empty() {
            let id = self.next_id();
            let r = write(self.engine(), id, request(step_writes(step))).unwrap();
            self.kinds.insert(r.sequence, "write");
        }
        if let Some(plan) = plan {
            self.activate(plan);
        }
        if !retry.is_empty() {
            self.retry(retry);
        }
    }

    fn act(&mut self, action: &Action, reopening: bool) {
        self.send(&action.step);
        for _ in 0..action.epochs {
            self.engine().step().unwrap();
        }
        if reopening && action.reopen {
            let before = self.engine().status();
            self.engine.take().unwrap().close(false).unwrap();
            self.backend.reopen();
            self.engine = Some(self.backend.engine(settings(true)));
            let after = self.engine().status();
            assert_eq!(
                (after.published, after.accepted, after.applied),
                (before.published, before.accepted, before.applied),
                "{}: what the engine reopens on",
                self.backend.name
            );
        }
    }

    /// Lifts every failure, retries every instance, and builds and
    /// refreshes until there is nothing left to do.
    fn settle(&mut self) {
        let every = self.plan.instances.keys().cloned().collect();
        let lifted = lift(self.plan.clone(), &every);
        self.activate(lifted);
        self.retry(Default::default());
        loop {
            while self.engine().step().unwrap().is_some() {}
            if !self.refresh() {
                break;
            }
        }
    }

    /// Refreshes once: whether there was anything to refresh.
    fn refresh(&mut self) -> bool {
        match self.engine().refresh_once().unwrap() {
            Some(r) => {
                self.kinds.insert(r.sequence, "refresh");
                true
            }
            None => false,
        }
    }

    /// Everything a reader sees, and the epochs' records.
    fn state(
        &self,
    ) -> (
        BTreeMap<String, escapement_repair::testing::Series>,
        Vec<EpochRecord>,
    ) {
        let store = self.backend.store();
        let n = self.engine().status().published;
        let mut seen = everything(&*store, n);
        seen.insert(
            "(records)".into(),
            store
                .maintenance(n)
                .unwrap()
                .into_iter()
                .enumerate()
                .map(|(k, (id, r))| {
                    let text = format!("{id} {} {} {:?}", r.definition, r.reflects, r.error);
                    (k as i64, escapement_series::Value::Text(text))
                })
                .collect(),
        );
        (seen, records(self.engine()))
    }
}

fn recovers(backend: &dyn Fn() -> Backend, cases: u32) {
    let strategy = (
        plans().prop_map(|p| prepare_with(p, FLAVOR)),
        actions(refreshing_steps(10)),
    );
    runner(cases)
        .run(&strategy, |(plan, actions)| {
            let mut ours = Run::new(backend(), &plan);
            let mut straight = Run::new(Backend::memory(), &plan);
            for action in &actions {
                ours.act(action, true);
                straight.act(action, false);
            }
            prop_assert_eq!(ours.state(), straight.state(), "{}", ours.backend.name);
            ours.settle();
            straight.settle();
            prop_assert_eq!(
                ours.state(),
                straight.state(),
                "{} settled",
                ours.backend.name
            );

            let store = ours.backend.store();
            let n = ours.engine().status().published;
            if let Err(e) = current(&*store, n) {
                prop_assert!(false, "{} settled: {}", ours.backend.name, e);
            }
            applied_in_order(&*store, &records(ours.engine()))?;
            composed(&records(ours.engine()), &ours.kinds)?;
            Ok(())
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// Pruning

fn prunes(backend: &dyn Fn() -> Backend, cases: u32) {
    let strategy = (
        plans().prop_map(|p| prepare_with(p, FLAVOR)),
        actions(prop_oneof![failing_steps(10), refreshing_steps(10)]),
        prop::collection::vec(prop::option::weighted(0.4, 0u64..4), 10),
    );
    runner(cases)
        .run(&strategy, |(plan, actions, prunes)| {
            let mut run = Run::new(backend(), &plan);
            let store = run.backend.store();
            let mut seen: BTreeMap<u64, BTreeMap<String, escapement_repair::testing::Series>> =
                BTreeMap::new();
            let look = |seen: &mut BTreeMap<_, _>| {
                for e in store.retention().unwrap()..=store.published().unwrap() {
                    seen.entry(e).or_insert_with(|| everything(&*store, e));
                }
            };
            look(&mut seen);
            for (action, prune) in actions.iter().zip(prunes.iter().cycle()) {
                run.act(action, false);
                look(&mut seen);
                let Some(back) = prune else { continue };
                let published = store.published().unwrap();
                let before = published.saturating_sub(*back);
                let point = run.engine().prune(before).unwrap();
                prop_assert!(point <= before.max(store.retention().unwrap()));
                if let Some((_, pinned)) = run.engine().status().refreshing {
                    prop_assert!(point <= pinned);
                }
                for staging in store.staging().unwrap().values() {
                    prop_assert!(point <= staging.pinned, "a staged refresh's pin");
                }
                for record in store.maintenance(published).unwrap().values() {
                    prop_assert!(point <= record.reflects, "a record's reflects");
                }
                for e in point..=published {
                    prop_assert_eq!(&everything(&*store, e), &seen[&e], "epoch {}", e);
                }
                if point > 0 {
                    prop_assert!(run.engine().snapshot_at(point - 1).is_err());
                }
            }
            run.settle();
            let n = run.engine().status().published;
            if let Err(e) = current(&*store, n) {
                prop_assert!(false, "{} settled: {}", run.backend.name, e);
            }
            drop(store);
            Ok(())
        })
        .unwrap();
}

// ---------------------------------------------------------------------------
// The backends

#[test]
fn memory_many_writers() {
    many_writers(&Backend::memory, 32);
}

#[test]
fn memory_recovers() {
    recovers(&Backend::memory, 96);
}

#[test]
fn memory_prunes() {
    prunes(&Backend::memory, 96);
}

#[test]
fn duckdb_many_writers() {
    many_writers(&Backend::duckdb, 6);
}

#[test]
fn duckdb_recovers() {
    recovers(&Backend::duckdb, 8);
}

#[test]
fn duckdb_prunes() {
    prunes(&Backend::duckdb, 6);
}

#[cfg(feature = "postgres")]
mod postgres {
    use super::*;

    #[test]
    fn postgres_many_writers() {
        many_writers(&Backend::postgres, 4);
    }

    #[test]
    fn postgres_recovers() {
        recovers(&Backend::postgres, 6);
    }

    #[test]
    fn postgres_prunes() {
        prunes(&Backend::postgres, 4);
    }
}
