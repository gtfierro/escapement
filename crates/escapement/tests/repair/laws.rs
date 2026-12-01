//! The laws of an epoch, on the memory store with the reference executor.

use escapement::geometry::IntervalSet;
use escapement::plan::testing::plans;
use escapement::plan::{Class, Plan, compare};
use escapement::repair::testing::{
    Flavor, History, Series, Step, Write, changes, check_maintenance, edit_with, epoch,
    failing_steps, functions, output_of, prepare_with, prepared_plans, recompute, refresh_all,
    refreshing_steps, run_history, sources, steps, stored,
};
use escapement::repair::{Built, Epoch, Settings, Status, preview};
use escapement::series::{MemoryStore, Store};
use proptest::prelude::*;
use std::collections::BTreeMap;

const MIXED: Flavor = Flavor::MIXED;

/// Recovery is exact: once every failure is lifted, every instance
/// retried and every asynchronous one refreshed, there are no records and
/// every stream equals the oracle's.
fn recovers(store: &MemoryStore) -> Result<(), TestCaseError> {
    let functions = functions();
    let plan = store.plan(store.published().unwrap()).unwrap();
    let every = plan
        .instances
        .keys()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let lifted = escapement::repair::testing::lift(plan, &every);
    let e = Epoch::new(changes(store, &[]))
        .activating(&lifted)
        .retrying(every.clone());
    epoch(store, &functions, &settings(), e).unwrap();
    let n = refresh_all(store, &functions, &settings()).unwrap();
    prop_assert_eq!(
        store.maintenance(n).unwrap(),
        Default::default(),
        "records after recovery"
    );
    let expected = recompute(store, &functions, &lifted, n).expect("the oracle");
    prop_assert_eq!(outputs(store, &lifted, n), expected);
    Ok(())
}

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
        .filter(|s| s.kind == escapement::series::StreamKind::Derived)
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
        run_history(&store, &functions(), &settings(), plan, &steps, Flavor::PLAIN, |plan, n, built| {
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
        run_history(&store, &functions, &settings(), plan, &steps, Flavor::PLAIN, |_, n, _| {
            check_maintenance(&store, &functions, n).map_err(TestCaseError::fail)
        })?;
        recovers(&store)?;
    }

    /// The same with asynchronous templates refreshed at random points,
    /// some pinned epochs back, and recovery refreshing every one.
    #[test]
    fn the_maintenance_law_with_refreshes(
        plan in plans().prop_map(|p| prepare_with(p, Flavor::ASYNCHRONOUS)),
        steps in refreshing_steps(10),
    ) {
        let store = MemoryStore::new();
        let functions = functions();
        run_history(&store, &functions, &settings(), plan, &steps, Flavor::ASYNCHRONOUS, |_, n, _| {
            check_maintenance(&store, &functions, n).map_err(TestCaseError::fail)
        })?;
        recovers(&store)?;
    }

    /// The same history with random row budgets and thread counts, with
    /// runs shared or not, builds the same epochs, but for the work they
    /// took: runs and rows;
    /// templates that tell `-0.0` from `0.0`, asynchronous templates and
    /// their refreshes, and random limits, included.
    #[test]
    fn runs_are_invisible(
        plan in plans().prop_map(|p| prepare_with(p, MIXED)),
        steps in refreshing_steps(6),
        budgets in prop::collection::vec((1usize..40, 1usize..5, any::<bool>()), 7..=7),
        limits in (prop::option::of(1u64..30), prop::option::of(1u64..200), prop::option::of(1u64..30)),
    ) {
        let limits = escapement::repair::Limits {
            windows: limits.0.unwrap_or(u64::MAX),
            input_rows: limits.1.unwrap_or(u64::MAX),
            output_rows: limits.2.unwrap_or(u64::MAX),
        };
        let one = |budget: Option<(usize, usize, bool)>| {
            let store = MemoryStore::new();
            let mut builts = Vec::new();
            let mut settings = settings();
            settings.limits = limits;
            if let Some((row_budget, threads, share)) = budget {
                settings.row_budget = row_budget;
                settings.threads = threads;
                settings.share_runs = share;
            }
            run_history(&store, &functions(), &settings, plan.clone(), &steps, MIXED, |_, _, built| {
                builts.push(escapement::repair::testing::without_work(built.clone()));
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
    fn order_does_not_matter(plan in prepared_plans(), writes in escapement::repair::testing::writes(12)) {
        let all = MemoryStore::new();
        run_history(&all, &functions(), &settings(), plan.clone(), &[Step::Write(writes.clone())], Flavor::PLAIN, |_, _, _| Ok::<(), TestCaseError>(())).unwrap();
        let each = MemoryStore::new();
        let steps: Vec<Step> = writes.iter().map(|w| Step::Write(vec![w.clone()])).collect();
        run_history(&each, &functions(), &settings(), plan.clone(), &steps, Flavor::PLAIN, |_, _, _| Ok::<(), TestCaseError>(())).unwrap();
        prop_assert_eq!(
            derived(&all, all.published().unwrap()),
            derived(&each, each.published().unwrap())
        );
    }

    /// Preview bounds what an activation alone does, and writes nothing:
    /// an instance it does not mark as reading a changing one evaluates at
    /// most the windows it counts, reads at most the rows, and with neither
    /// windows nor output rows counted keeps its output.
    #[test]
    fn preview_bounds_what_an_activation_evaluates(plan in prepared_plans(), steps in steps(6)) {
        let store = MemoryStore::new();
        let functions = functions();
        let settings = settings();
        let (mut history, _, _) = History::start(&store, &functions, &settings, plan, Flavor::PLAIN).unwrap();
        for step in &steps {
            let Step::Activate(edits, writes) = step else {
                history.step(&store, step).unwrap();
                continue;
            };
            history.step(&store, &Step::Write(writes.clone())).unwrap();
            let active = history.plan().clone();
            let next = edit_with(&active, edits, Flavor::PLAIN);
            let before = store.published().unwrap();
            let preview = preview(&store, &settings.limits, &next).unwrap();
            prop_assert_eq!(store.published().unwrap(), before, "preview published");
            prop_assert_eq!(preview.base, before);
            let classes = compare(&active, &next).instances;
            prop_assert_eq!(
                preview.instances.iter().map(|(id, p)| (id.clone(), p.change)).collect::<BTreeMap<_, _>>(),
                classes
            );
            let (built, n) = history.step(&store, &Step::Activate(edits.clone(), Vec::new())).unwrap();
            for (id, p) in preview.instances.iter().filter(|(_, p)| !p.may_change) {
                let Some(report) = built.report.instances.get(id) else { continue };
                if p.change == Class::Removed {
                    continue;
                }
                prop_assert!(report.evaluated.len() as u64 <= p.windows, "{} evaluated {:?}, preview {:?}", id, report.evaluated, p);
                prop_assert!(report.input_rows <= p.input_rows, "{} read {}, preview {:?}", id, report.input_rows, p);
                if p.windows == 0 && p.output_rows == 0 {
                    prop_assert_eq!(output_of(&store, &next, id, n), output_of(&store, &next, id, n - 1), "{} changed", id);
                }
            }
        }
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
            Flavor::PLAIN,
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

/// The histories with refreshes reach every status of an asynchronous
/// instance, and records of both kinds of error.
#[test]
fn refreshing_histories_reach_every_status() {
    use escapement::series::RecordError;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    let mut runner = TestRunner::deterministic();
    let mut seen: BTreeMap<Status, usize> = BTreeMap::new();
    let (mut failed, mut rejected) = (0, 0);
    let strategy = plans().prop_map(|p| prepare_with(p, Flavor::ASYNCHRONOUS));
    for _ in 0..300 {
        let plan = strategy.new_tree(&mut runner).unwrap().current();
        let steps = refreshing_steps(10)
            .new_tree(&mut runner)
            .unwrap()
            .current();
        let store = MemoryStore::new();
        run_history(
            &store,
            &functions(),
            &settings(),
            plan,
            &steps,
            Flavor::ASYNCHRONOUS,
            |plan, _, built| {
                for (id, r) in &built.report.instances {
                    let asynchronous = plan
                        .templates
                        .get(&id.template)
                        .is_some_and(|t| t.freshness == escapement::plan::Freshness::Asynchronous);
                    if asynchronous {
                        *seen.entry(r.status).or_default() += 1;
                    }
                }
                for record in built.records.values().flatten() {
                    match record.error {
                        Some(RecordError::Rejected { .. }) => rejected += 1,
                        Some(RecordError::Failed { .. }) => failed += 1,
                        None => {}
                    }
                }
                Ok::<(), TestCaseError>(())
            },
        )
        .unwrap();
    }
    println!("{seen:?}, {failed} failed, {rejected} rejected");
    for status in [
        Status::Skipped,
        Status::Applied,
        Status::Rejected,
        Status::Failed,
    ] {
        assert!(
            seen.get(&status).copied().unwrap_or(0) > 0,
            "{status:?} never happens: {seen:?}"
        );
    }
    assert!(failed > 0);
}

/// The maintenance law at every epoch of histories in which every
/// synchronous reader of an asynchronous instance fails on some of the
/// derived numbers it reads, and every asynchronous instance is refreshed
/// after each round of writes, so that many refreshes are rejected; and
/// recovery. Rejections are rare in the random histories, which these
/// complement.
#[test]
fn rejected_refreshes_keep_the_law() {
    use escapement::repair::testing::{readers_of_asynchronous, with_parameter, writes};
    use escapement::series::RecordError;
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    let mut runner = TestRunner::deterministic();
    let functions = functions();
    let strategy = plans()
        .prop_map(|p| prepare_with(p, Flavor::ASYNCHRONOUS))
        .prop_filter("a reader of an asynchronous instance", |p| {
            !readers_of_asynchronous(p).is_empty()
        });
    let (mut rejected, mut applied) = (0, 0);
    for _ in 0..100 {
        let plan = strategy.new_tree(&mut runner).unwrap().current();
        let m = (2i64..6).new_tree(&mut runner).unwrap().current();
        let rounds = prop::collection::vec(writes(8), 1..5)
            .new_tree(&mut runner)
            .unwrap()
            .current();
        let readers = readers_of_asynchronous(&plan).into_iter().collect();
        let plan = with_parameter(plan, &readers, "raise_value", Some(m.into()));
        let store = MemoryStore::new();
        let check = |n| check_maintenance(&store, &functions, n).unwrap();
        run_history(
            &store,
            &functions,
            &settings(),
            plan,
            &[],
            Flavor::ASYNCHRONOUS,
            |_, n, _| {
                check(n);
                Ok::<(), escapement::repair::Error>(())
            },
        )
        .unwrap();
        for w in rounds {
            let (_, n) = epoch(
                &store,
                &functions,
                &settings(),
                Epoch::new(changes(&store, &w)),
            )
            .unwrap();
            check(n);
            let plan = store.plan(n).unwrap();
            for id in escapement::repair::testing::asynchronous_instances(&plan) {
                let (_, e) = escapement::repair::testing::refresh_epoch(
                    &store,
                    &functions,
                    &settings(),
                    &id,
                    0,
                )
                .unwrap();
                let (built, n) = epoch(&store, &functions, &settings(), e).unwrap();
                check(n);
                match built.report.instances.get(&id).map(|r| r.status) {
                    Some(Status::Rejected) => {
                        rejected += 1;
                        assert!(built.changes.is_empty());
                        assert!(matches!(
                            store.maintenance(n).unwrap()[&id].error,
                            Some(RecordError::Rejected { .. })
                        ));
                    }
                    Some(Status::Applied) => applied += 1,
                    _ => {}
                }
            }
        }
        recovers(&store).unwrap();
    }
    println!("{rejected} rejected, {applied} applied");
    assert!(rejected >= 10, "{rejected} rejected");
}

/// Sharing runs changes nothing an epoch builds, the work it reports
/// included: random histories with failures, crashes and refreshes, at the
/// default row budget, where most instances need one run, with runs shared
/// and not. Random writes seldom dirty two instances of a template at once,
/// so each history ends with writes to every source. Most plans cannot
/// share a run at all: their templates have one instance, or instances at
/// different depths or asynchronous.
#[test]
fn shared_runs_build_what_runs_alone_do() {
    use escapement::repair::testing::{Counting, every_source};
    use proptest::strategy::ValueTree;
    use proptest::test_runner::TestRunner;
    let mut runner = TestRunner::deterministic();
    let functions = functions();
    let cases = 200;
    let (mut shared_runs, mut failures, mut sharing) = (0, 0, 0);
    for _ in 0..cases {
        let plan = prepare_with(plans().new_tree(&mut runner).unwrap().current(), MIXED);
        let mut steps = refreshing_steps(6).new_tree(&mut runner).unwrap().current();
        let t = (-20i64..0).new_tree(&mut runner).unwrap().current();
        for k in 0..2 {
            let times = (t + k..t + 100).step_by(7);
            steps.push(Step::Write(times.flat_map(every_source).collect()));
        }
        let [(shared, counted), (alone, _)] = [true, false].map(|share| {
            let store = MemoryStore::new();
            let executor = Counting::new(&functions);
            let settings = Settings {
                share_runs: share,
                ..settings()
            };
            let mut builts = Vec::new();
            run_history(
                &store,
                &executor,
                &settings,
                plan.clone(),
                &steps,
                MIXED,
                |_, _, built| {
                    builts.push(built.clone());
                    Ok::<(), escapement::repair::Error>(())
                },
            )
            .unwrap();
            (builts, (executor.shared(), executor.shared_failures()))
        });
        assert_eq!(shared, alone);
        shared_runs += counted.0;
        failures += counted.1;
        sharing += usize::from(counted.0 > 0);
    }
    let found =
        format!("{shared_runs} shared runs, {failures} failing, in {sharing} of {cases} histories");
    println!("{found}");
    assert!(sharing >= 25 && failures >= 5, "{found}");
}
