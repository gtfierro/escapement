//! The laws of an epoch, on the memory store with the reference executor.

use escapement_geometry::IntervalSet;
use escapement_plan::Plan;
use escapement_plan::testing::plans;
use escapement_repair::testing::{
    Series, Step, Write, changes, check_maintenance, epoch, failing_steps, functions, prepare_with,
    prepared_plans, recompute, run_history, sources, steps, stored,
};
use escapement_repair::{Built, Epoch, Settings, Status};
use escapement_series::{MemoryStore, Store};
use proptest::prelude::*;
use std::collections::BTreeMap;

fn config(cases: u32) -> ProptestConfig {
    ProptestConfig {
        cases,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn settings() -> Settings {
    Settings {
        threads: 2,
        ..Settings::default()
    }
}

/// Every output of `plan` as stored at `epoch`.
fn outputs(store: &dyn Store, plan: &Plan, epoch: u64) -> BTreeMap<String, Series> {
    plan.outputs()
        .map(|(stream, _, _)| (stream.to_owned(), stored(store, epoch, stream)))
        .collect()
}

/// Every derived stream of the store with readings at `epoch`.
fn derived(store: &dyn Store, epoch: u64) -> BTreeMap<String, Series> {
    store
        .streams()
        .unwrap()
        .into_iter()
        .filter(|s| s.kind == escapement_series::StreamKind::Derived)
        .map(|s| (s.name.clone(), stored(store, epoch, &s.name)))
        .filter(|(_, r)| !r.is_empty())
        .collect()
}

/// The dirty rule is sound: outside the bodies of the windows an instance
/// evaluated, what the oracle computes was already stored before the epoch.
fn sound(
    store: &dyn Store,
    plan: &Plan,
    n: u64,
    built: &Built,
    expected: &BTreeMap<String, Series>,
) -> Result<(), TestCaseError> {
    for (id, instance) in &plan.instances {
        let window = plan.templates[&id.template].window;
        let evaluated: IntervalSet = built
            .report
            .instances
            .get(id)
            .map(|r| r.evaluated.iter().map(|t| window.body(*t)).collect())
            .unwrap_or_default();
        for stream in instance.outputs.values() {
            let before = stored(store, n - 1, stream);
            for (t, v) in &expected[stream] {
                if !evaluated.contains(*t) {
                    prop_assert_eq!(
                        before.get(t),
                        Some(v),
                        "{} at {} was not evaluated",
                        stream,
                        t
                    );
                }
            }
        }
    }
    Ok(())
}

proptest! {
    #![proptest_config(config(300))]

    /// After every epoch of a history with no failures, every derived
    /// stream equals the oracle's recomputation and no other derived stream
    /// has readings; and the dirty rule is sound.
    #[test]
    fn the_function_law(plan in prepared_plans(), steps in steps(6)) {
        let store = MemoryStore::new();
        run_history(&store, &functions(), &settings(), plan, &steps, false, |plan, n, built| {
            for (id, r) in &built.report.instances {
                prop_assert_ne!(r.status, Status::Failed, "{} failed", id);
            }
            let expected = recompute(&store, &functions(), plan, n).expect("the oracle");
            prop_assert_eq!(outputs(&store, plan, n), expected.clone(), "epoch {}", n);
            let mut nonempty = expected.clone();
            nonempty.retain(|_, r| !r.is_empty());
            prop_assert_eq!(derived(&store, n), nonempty, "epoch {}", n);
            sound(&store, plan, n, built, &expected)
        })?;
    }

    /// The maintenance law at every epoch of a history with failures, with
    /// the hold rule; and once every failure is lifted and every instance
    /// retried, every stream equals the oracle's.
    #[test]
    fn the_maintenance_law(plan in prepared_plans(), steps in failing_steps(8)) {
        let store = MemoryStore::new();
        let functions = functions();
        run_history(&store, &functions, &settings(), plan, &steps, false, |_, n, _| {
            check_maintenance(&store, &functions, n).map_err(TestCaseError::fail)
        })?;
        // Recovery.
        let plan = store.plan(store.published().unwrap()).unwrap();
        let every = plan.instances.keys().cloned().collect::<std::collections::BTreeSet<_>>();
        let mut lifted = escapement_repair::testing::with_parameter(plan, &every, "raise_in", None);
        lifted = escapement_repair::testing::with_parameter(lifted, &every, "crash", None);
        let e = Epoch::new(changes(&store, &[])).activating(&lifted).retrying(every.clone());
        let (_, n) = epoch(&store, &functions, &settings(), e).unwrap();
        prop_assert!(store.maintenance(n).unwrap().is_empty(), "records after recovery");
        let expected = recompute(&store, &functions, &lifted, n).expect("the oracle");
        prop_assert_eq!(outputs(&store, &lifted, n), expected);
    }

    /// The same history with random row budgets and thread counts builds
    /// the same epochs, but for the work they took: runs and rows;
    /// templates that tell `-0.0` from `0.0`, and random limits, included.
    #[test]
    fn runs_are_invisible(
        plan in plans().prop_map(|p| prepare_with(p, true)),
        steps in failing_steps(6),
        budgets in prop::collection::vec((1usize..40, 1usize..5), 7..=7),
        limits in (prop::option::of(1u64..30), prop::option::of(1u64..200), prop::option::of(1u64..30)),
    ) {
        let limits = escapement_repair::Limits {
            windows: limits.0.unwrap_or(u64::MAX),
            input_rows: limits.1.unwrap_or(u64::MAX),
            output_rows: limits.2.unwrap_or(u64::MAX),
        };
        let one = |budget: Option<(usize, usize)>| {
            let store = MemoryStore::new();
            let mut builts = Vec::new();
            let mut settings = settings();
            settings.limits = limits;
            if let Some((row_budget, threads)) = budget {
                settings.row_budget = row_budget;
                settings.threads = threads;
            }
            run_history(&store, &functions(), &settings, plan.clone(), &steps, true, |_, _, built| {
                let mut built = built.clone();
                for r in built.report.instances.values_mut() {
                    r.runs = 0;
                    r.input_rows = 0;
                    r.output_rows = 0;
                }
                builts.push(built);
                Ok::<(), TestCaseError>(())
            }).unwrap();
            builts
        };
        let reference = one(None);
        for b in &budgets {
            prop_assert_eq!(&one(Some(*b)), &reference, "{:?}", b);
        }
    }

    /// The same writes in one epoch or in many give the same snapshot.
    #[test]
    fn order_does_not_matter(plan in prepared_plans(), writes in escapement_repair::testing::writes(12)) {
        let all = MemoryStore::new();
        run_history(&all, &functions(), &settings(), plan.clone(), &[Step::Write(writes.clone())], false, |_, _, _| Ok::<(), TestCaseError>(())).unwrap();
        let each = MemoryStore::new();
        let steps: Vec<Step> = writes.iter().map(|w| Step::Write(vec![w.clone()])).collect();
        run_history(&each, &functions(), &settings(), plan.clone(), &steps, false, |_, _, _| Ok::<(), TestCaseError>(())).unwrap();
        prop_assert_eq!(
            derived(&all, all.published().unwrap()),
            derived(&each, each.published().unwrap())
        );
    }
}

#[test]
fn an_empty_history_builds() {
    let store = MemoryStore::new();
    sources(&store);
    let w: Vec<Write> = Vec::new();
    let (built, _) = epoch(
        &store,
        &functions(),
        &settings(),
        Epoch::new(changes(&store, &w)),
    )
    .unwrap();
    assert!(built.changes.is_empty());
}

/// The histories the maintenance law runs reach every status, and records
/// with and without errors.
#[test]
fn failing_histories_reach_every_status() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    let mut runner = TestRunner::deterministic();
    let mut seen: BTreeMap<Status, usize> = BTreeMap::new();
    let (mut errors, mut holds) = (0, 0);
    for _ in 0..200 {
        let plan = prepared_plans().new_tree(&mut runner).unwrap().current();
        let steps = failing_steps(8).new_tree(&mut runner).unwrap().current();
        let store = MemoryStore::new();
        run_history(
            &store,
            &functions(),
            &settings(),
            plan,
            &steps,
            false,
            |_, _, built| {
                for r in built.report.instances.values() {
                    *seen.entry(r.status).or_default() += 1;
                }
                for record in built.records.values().flatten() {
                    if record.error.is_some() {
                        errors += 1;
                    } else {
                        holds += 1;
                    }
                }
                Ok::<(), TestCaseError>(())
            },
        )
        .unwrap();
    }
    println!("{seen:?}, {errors} records with errors, {holds} without");
    for status in [
        Status::Evaluated,
        Status::Current,
        Status::Held,
        Status::Failed,
        Status::Kept,
        Status::Removed,
    ] {
        assert!(
            seen.get(&status).copied().unwrap_or(0) > 0,
            "{status:?} never happens: {seen:?}"
        );
    }
    assert!(errors > 0 && holds > 0);
}
