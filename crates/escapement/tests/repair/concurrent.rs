//! Build passes that commit on top of live passes (`docs/execution.md`,
//! "Build passes"): the evaluator plans a build pass, runs it
//! on a thread of its own, and commits a live pass for every source epoch
//! published meanwhile; `repair::reconcile` then drops the turns that the
//! live passes made stale, and the rest of the build commits at the cursor
//! they left.
//!
//! A build pass reads only its own cursor and published epoch, which no
//! later epoch changes, so running it before or after the live passes it
//! overlaps computes the same pass as running it beside them. The test
//! does both, in turn, on one thread:
//!
//! ```text
//!   plan the build at (G0, P0) ─► [run it] ─► live passes, each committed
//!                                              │  (writes aimed at frontiers)
//!                     [or run it here] ◄───────┘
//!   reconcile ─► commit at G1 ─► the laws at every published epoch
//! ```

use super::building::{Probe, add, out, sum, templates};
use crate::support::MemoryStore;
use crate::support::plan::{SOURCES, activity, source};
use crate::support::repair::{
    FAILURES, HORIZON, Write, bounded_prepared_plans, changes, check_maintenance, functions,
    recompute, sources, stored, with_parameter,
};
use escapement::geometry::{Interval, Time};
use escapement::plan::{InstanceId, Json, Plan};
use escapement::repair::{
    self, Build, Evaluated, Memory, Pass, Settings, commit, live_with, publish_sources, reconcile,
};
use escapement::series::{Records, Store, Value};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Where a write lands in event time, against the frontier of the
/// instance it is aimed at: before it, at it, after it, or anywhere in the
/// readings' range. An instance with no record, or none built, has no
/// frontier, and its writes land anywhere.
#[derive(Clone, Copy, Debug)]
enum Side {
    Behind,
    At,
    Ahead,
    Anywhere,
}

/// What a write does to the source stream it lands on.
#[derive(Clone, Copy, Debug)]
enum Kind {
    /// A put at the time, a new key or not.
    Insert,
    /// A put at the stored key nearest the time: a correction.
    Correct,
    /// A delete of `[t, t + len)`.
    Delete(i64),
}

/// A write aimed at an instance: it lands on a source stream the instance
/// reads, itself or through its inputs, near its frontier as the records
/// stand when the write is made.
#[derive(Clone, Debug)]
struct Aimed {
    instance: usize,
    input: usize,
    side: Side,
    offset: i64,
    kind: Kind,
    value: f64,
}

/// A plan change or a retry, made in the first source epoch of a round.
#[derive(Clone, Debug)]
enum Change {
    /// Instance `n` gets parameter `k`: redefined, so it builds again.
    Redefine(usize, i64),
    /// Instance `n` raises at its anchors in `[from, to)`.
    Raise(usize, Time, Time),
    /// Instance `n` neither raises nor crashes.
    Lift(usize),
    /// Instance `n` is retried on request.
    Retry(usize),
    /// Instance `n` gets a new active interval: rebound, so the windows
    /// whose eligibility changes are evaluated or retracted.
    Bound(usize, Interval),
}

/// One build pass and the source epochs that publish while it runs, each
/// followed by its live pass. `early`: the build is evaluated before the
/// live passes rather than after.
#[derive(Clone, Debug)]
struct Round {
    early: bool,
    /// A second build pass is planned beside the first, as the evaluator
    /// plans the next while one runs, and the two commit in either order.
    beside: Option<bool>,
    epochs: Vec<Vec<Aimed>>,
    change: Option<Change>,
}

fn aimed() -> impl Strategy<Value = Aimed> {
    let side = prop_oneof![
        3 => Just(Side::Behind),
        1 => Just(Side::At),
        3 => Just(Side::Ahead),
        1 => Just(Side::Anywhere),
    ];
    let kind = prop_oneof![
        3 => Just(Kind::Insert),
        3 => Just(Kind::Correct),
        1 => prop_oneof![Just(1i64), 1i64..30].prop_map(Kind::Delete),
    ];
    (
        any::<usize>(),
        any::<usize>(),
        side,
        -3 * HORIZON..3 * HORIZON,
        kind,
        -40i32..40,
    )
        .prop_map(|(instance, input, side, offset, kind, v)| Aimed {
            instance,
            input,
            side,
            offset,
            kind,
            value: f64::from(v) / 4.0,
        })
}

fn change() -> impl Strategy<Value = Change> {
    prop_oneof![
        2 => (any::<usize>(), 1i64..4).prop_map(|(n, k)| Change::Redefine(n, k)),
        2 => (any::<usize>(), -HORIZON..2 * HORIZON, 1i64..60)
            .prop_map(|(n, from, len)| Change::Raise(n, from, from + len)),
        2 => any::<usize>().prop_map(Change::Lift),
        1 => any::<usize>().prop_map(Change::Retry),
        2 => (any::<usize>(), activity()).prop_map(|(n, a)| Change::Bound(n, a)),
    ]
}

fn rounds() -> impl Strategy<Value = Vec<Round>> {
    let round = (
        any::<bool>(),
        prop::option::weighted(0.5, any::<bool>()),
        prop::collection::vec(prop::collection::vec(aimed(), 1..4), 0..4),
        prop::option::weighted(0.15, change()),
    )
        .prop_map(|(early, beside, epochs, change)| Round {
            early,
            beside,
            epochs,
            change,
        });
    prop::collection::vec(round, 1..12)
}

/// A plan of the `sum`, `look` and `total` templates with a chain, a
/// diamond and a running total, each instance with its parameter `k`:
///
/// ```text
///   src:0 ─► a ─► b (look) ─► c
///            │    └──────────► d ◄── src:1
///            └──► e ──────────►┘
///   src:2 ─► r (total) ─► s (look) ◄── src:3
/// ```
fn shaped(ks: [i64; 7]) -> Plan {
    let mut plan = templates();
    let k = |n: usize| [("k", Json::from(ks[n]))];
    let a = add(&mut plan, "sum", "a", &["src:0"], &k(0));
    let b = add(&mut plan, "look", "b", &[&out(&a)], &k(1));
    add(&mut plan, "sum", "c", &[&out(&b)], &k(2));
    let e = add(&mut plan, "sum", "e", &[&out(&a)], &k(3));
    add(&mut plan, "sum", "d", &[&out(&b), &out(&e), "src:1"], &k(4));
    let r = add(&mut plan, "total", "r", &["src:2"], &k(5));
    add(&mut plan, "look", "s", &[&out(&r), "src:3"], &k(6));
    plan
}

fn plans() -> impl Strategy<Value = Plan> {
    prop_oneof![
        bounded_prepared_plans(),
        prop::array::uniform7(1i64..4).prop_map(shaped),
    ]
}

/// The source streams `id` reads, itself or through its inputs, by index.
fn reached(plan: &Plan, id: &InstanceId) -> Vec<usize> {
    let owners: BTreeMap<&str, &InstanceId> = plan.outputs().map(|(s, i, _)| (s, i)).collect();
    let mut found = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut next = vec![id];
    while let Some(id) = next.pop() {
        if !seen.insert(id) {
            continue;
        }
        for b in plan.bindings_of(id) {
            match owners.get(b.stream.as_str()) {
                Some(input) => next.push(input),
                None => found.extend((0..SOURCES).filter(|n| source(*n) == b.stream)),
            }
        }
    }
    found.into_iter().collect()
}

/// The write `aimed` makes on `store` under `plan`, with the records as
/// they stand.
fn resolve(store: &dyn Store, plan: &Plan, records: &Records, aimed: &Aimed) -> Write {
    let ids: Vec<&InstanceId> = plan.instances.keys().collect();
    let id = ids.get(aimed.instance % ids.len().max(1)).copied();
    let inputs = id.map(|id| reached(plan, id)).unwrap_or_default();
    let n = match inputs.is_empty() {
        true => aimed.input % SOURCES,
        false => inputs[aimed.input % inputs.len()],
    };
    let anywhere = aimed.offset.rem_euclid(3 * HORIZON) - HORIZON;
    let frontier = id
        .and_then(|id| records.get(id))
        .map(|r| r.frontier)
        .filter(|f| *f > Time::MIN && *f < Time::MAX);
    let d = aimed.offset.rem_euclid(30);
    let t = match (frontier, aimed.side) {
        (None, _) | (_, Side::Anywhere) => anywhere,
        (Some(f), Side::Behind) => f - 1 - d,
        (Some(f), Side::At) => f + d % 3,
        (Some(f), Side::Ahead) => f + d,
    };
    let value = Value::Number(aimed.value);
    match aimed.kind {
        Kind::Insert => Write::Put(n, t, value),
        Kind::Correct => {
            let series = stored(store, store.published().unwrap(), &source(n));
            let nearest = series.keys().min_by_key(|k| (*k - t).abs()).copied();
            Write::Put(n, nearest.unwrap_or(t), value)
        }
        Kind::Delete(len) => Write::Delete(n, t, len),
    }
}

/// `plan` after `change`, and the instances it retries.
fn changed(plan: &Plan, change: &Change) -> (Option<Plan>, BTreeSet<InstanceId>) {
    let nth = |n: usize| -> BTreeSet<InstanceId> {
        let ids: Vec<&InstanceId> = plan.instances.keys().collect();
        ids.get(n % ids.len().max(1))
            .map(|id| (*id).clone())
            .into_iter()
            .collect()
    };
    let set = |n, name, value| Some(with_parameter(plan.clone(), &nth(n), name, value));
    match change {
        Change::Redefine(n, k) => (set(*n, "k", Some(Json::from(*k))), BTreeSet::new()),
        Change::Raise(n, from, to) => {
            let range = Some(Json::from(vec![*from, *to]));
            (set(*n, "raise_in", range), BTreeSet::new())
        }
        Change::Lift(n) => {
            let lifted = FAILURES.iter().fold(plan.clone(), |p, name| {
                with_parameter(p, &nth(*n), name, None)
            });
            (Some(lifted), BTreeSet::new())
        }
        Change::Retry(n) => (None, nth(*n)),
        Change::Bound(n, active) => {
            let mut bounded = plan.clone();
            for id in nth(*n) {
                bounded.instances.get_mut(&id).expect("exists").active = *active;
            }
            (Some(bounded), BTreeSet::new())
        }
    }
}

/// What reconcile did over every case.
#[derive(Default)]
struct Tally {
    /// Build passes reconciled after live passes committed under them.
    overlapped: AtomicUsize,
    /// Instance turns those passes made, before reconcile.
    turns: AtomicUsize,
    /// Of those, the turns reconcile dropped one by one.
    dropped: AtomicUsize,
    /// Passes dropped whole, because a plan was activated under them.
    whole: AtomicUsize,
    /// Passes some of whose turns were dropped and the rest committed.
    partly: AtomicUsize,
    /// Live passes that spent their budget, and so left work to build.
    spent: AtomicUsize,
    /// Live passes whose read point the budget's keys pulled back.
    pulled: AtomicUsize,
    /// Build passes planned beside another in flight that committed turns.
    beside: AtomicUsize,
}

/// The maintenance law and the frontier law hold at every epoch published
/// while build passes and live passes interleave as the evaluator runs
/// them: a build pass planned, live passes committed under it for random
/// source epochs, then the build reconciled and committed at the cursor
/// they left, round after round. The writes are inserts, corrections and
/// deletes aimed behind, at and ahead of frontiers, to instances built,
/// building, held, and reading their own output, on random plans and on a
/// plan with a chain, a diamond and a running total; some rounds redefine,
/// fail, lift or retry an instance. Once the rounds are done, failures are
/// lifted, every instance retried, and build passes run until no record is
/// left: every stream then equals the oracle at the last epoch.
///
/// The budget is a few rows and `read_span` a few windows, so that live
/// passes leave work to build (section 4 of the design) and read points
/// are pulled back, as often as builds are dropped.
#[test]
fn the_laws_hold_while_live_passes_commit_under_a_build() {
    let tally = Tally::default();
    let config = ProptestConfig {
        cases: 300,
        failure_persistence: None,
        ..ProptestConfig::default()
    };
    proptest!(config, |(
        plan in plans(),
        initial in prop::collection::vec(aimed(), 0..12),
        rounds in rounds(),
        pass_rows in 2usize..40,
        read_span in 0u64..60,
    )| {
        let store = MemoryStore::new();
        let probe = Probe::default();
        let functions = functions().per_window(crate::support::exec::MODULE, "sum", sum(&probe));
        // `sum` raises on `raise_in` only for the instances the probe
        // names: every one here, so that the parameter alone decides.
        probe.raising.lock().unwrap().extend(plan.instances.keys().map(|i| i.key.clone()));
        let settings = Settings {
            pass_rows,
            read_span,
            build_bucket: 7,
            threads: 2,
            ..Settings::default()
        };
        let mut memory = Memory::default();
        let mut plan = plan;
        let law = |n| check_maintenance(&store, &functions, n).map_err(TestCaseError::fail);
        // Live passes, as the evaluator runs them, until `e` is read.
        let live = |memory: &mut Memory, e: repair::Epoch| -> Result<(), TestCaseError> {
            publish_sources(&store, &e).unwrap();
            while let Some(pass) = Pass::next_within(&store, settings.pass_keys()).unwrap() {
                if pass.through < store.published().unwrap() {
                    tally.pulled.fetch_add(1, Ordering::Relaxed);
                }
                let mut built = live_with(&store, &functions, &settings, &pass, memory).unwrap();
                if built.rows.0 >= pass_rows as u64 {
                    tally.spent.fetch_add(1, Ordering::Relaxed);
                }
                let n = commit(&store, &mut built).unwrap();
                memory.committed(&built.records, &built.forced, n);
                law(n)?;
            }
            Ok(())
        };
        // One build pass, or two planned one beside the other, with
        // `round`'s source epochs committing under them. Whether a build
        // pass was planned.
        let round = |memory: &mut Memory, plan: &mut Plan, round: &Round| -> Result<bool, TestCaseError> {
            let build = match memory.may_build() {
                true => Build::plan(&store, &functions, &settings, &Pass::build(&store).unwrap(), memory, &BTreeSet::new()).unwrap(),
                false => None,
            };
            let second = match (&build, round.beside) {
                (Some(first), Some(_)) if memory.may_build() => Build::plan(&store, &functions, &settings, &Pass::build(&store).unwrap(), memory, first.reach()).unwrap(),
                _ => None,
            };
            let mut builds: Vec<(Build, Option<Evaluated>)> = build.into_iter().chain(second).map(|b| {
                let early = round.early.then(|| b.evaluate(&store, &functions, &settings).unwrap());
                (b, early)
            }).collect();
            if round.beside == Some(true) {
                builds.reverse();
            }
            let mut activated = false;
            for (k, aimed) in round.epochs.iter().enumerate() {
                let writes: Vec<Write> = aimed
                    .iter()
                    .map(|a| resolve(&store, plan, memory.records(), a))
                    .collect();
                let mut e = repair::Epoch::new(changes(&store, &writes));
                let mut next = None;
                if let (0, Some(change)) = (k, &round.change) {
                    let (p, retry) = changed(plan, change);
                    e = e.retrying(retry);
                    next = p;
                }
                if let Some(p) = &next {
                    e = e.activating(p);
                }
                live(memory, e)?;
                if let Some(p) = next {
                    activated |= !builds.is_empty();
                    *plan = p;
                }
            }
            if builds.is_empty() {
                return Ok(false);
            }
            let two = builds.len() == 2;
            for (build, evaluated) in builds {
                let mut evaluated = match evaluated {
                    Some(e) => e,
                    None => build.evaluate(&store, &functions, &settings).unwrap(),
                };
                let turns: BTreeSet<&InstanceId> =
                    evaluated.changed.iter().chain(evaluated.records.keys()).collect();
                let turns = turns.len();
                let go = reconcile(&store, &mut evaluated, &build, memory.records(), memory.forcing()).unwrap();
                if !round.epochs.is_empty() {
                    tally.overlapped.fetch_add(1, Ordering::Relaxed);
                    tally.turns.fetch_add(turns, Ordering::Relaxed);
                    if activated {
                        tally.whole.fetch_add(1, Ordering::Relaxed);
                    } else if !evaluated.dropped.is_empty() {
                        tally.dropped.fetch_add(evaluated.dropped.len(), Ordering::Relaxed);
                        tally.partly.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if go {
                    let n = commit(&store, &mut evaluated).unwrap();
                    memory.committed(&evaluated.records, &evaluated.forced, n);
                    if evaluated.records.is_empty() && evaluated.forced.is_empty() {
                        memory.stuck();
                    }
                    if two && turns > 0 {
                        tally.beside.fetch_add(1, Ordering::Relaxed);
                    }
                    law(n)?;
                }
            }
            Ok(true)
        };
        sources(&store);
        let first: Vec<Write> = initial
            .iter()
            .map(|a| resolve(&store, &plan, &Records::new(), a))
            .collect();
        live(&mut memory, repair::Epoch::new(changes(&store, &first)).activating(&plan))?;
        for r in &rounds {
            round(&mut memory, &mut plan, r)?;
        }
        // Failures lifted and every instance retried, then build passes
        // with nothing writing until no record is left.
        let every: BTreeSet<InstanceId> = plan.instances.keys().cloned().collect();
        let lifted = FAILURES
            .iter()
            .fold(plan.clone(), |p, name| with_parameter(p, &every, name, None));
        live(&mut memory, repair::Epoch::new(changes(&store, &[])).activating(&lifted).retrying(every))?;
        plan = lifted;
        let quiet = Round { early: false, beside: None, epochs: Vec::new(), change: None };
        let mut passes = 0;
        while round(&mut memory, &mut plan, &quiet)? {
            passes += 1;
            prop_assert!(passes < 2000, "a build that never ends");
        }
        let n = store.published().unwrap();
        prop_assert_eq!(store.maintenance(n).unwrap(), Default::default(), "records after the build");
        let expected = recompute(&store, &functions, &plan, n).expect("the oracle");
        for (stream, series) in expected {
            prop_assert_eq!(stored(&store, n, &stream), series, "{}", stream);
        }
    });
    let get = |a: &AtomicUsize| a.load(Ordering::Relaxed);
    println!(
        "{} build passes overlapped live passes, with {} instance turns: {} turns dropped one by one in {} passes, {} passes dropped whole; {} live passes spent their budget, {} had their read point pulled back; {} build passes of two in flight committed turns",
        get(&tally.overlapped),
        get(&tally.turns),
        get(&tally.dropped),
        get(&tally.partly),
        get(&tally.whole),
        get(&tally.spent),
        get(&tally.pulled),
        get(&tally.beside),
    );
    assert!(
        get(&tally.dropped) > 0,
        "no case made reconcile drop a turn"
    );
    assert!(get(&tally.spent) > 0, "no live pass spent its budget");
    assert!(
        get(&tally.beside) > 0,
        "no build pass planned beside another committed"
    );
}
