//! The laws of a live pass, on the memory store with the reference
//! executor. Each step of a history publishes a source epoch and the pass
//! over it, and the laws are checked at the pass's epoch.

use crate::support::MemoryStore;
use crate::support::plan::bounded_plans;
use crate::support::repair::{
    Flavor, History, Series, Step, Write, bounded_failing_steps, bounded_prepared_plans,
    bounded_steps, changes, check_maintenance, edit_with, epoch, failing_steps, functions,
    output_of, prepare_with, prepared_plans, recompute, run_history, sources, stored,
};
use escapement::geometry::{Anchors, IntervalSet};
use escapement::plan::{Class, InstanceId, Plan, compare};
use escapement::repair::{Epoch, Evaluated, Preview, Settings, Status, preview};
use escapement::series::RecordChanges;
use escapement::series::Store;
use proptest::prelude::*;
use std::collections::BTreeMap;

const SIGNED: Flavor = Flavor::SIGNED;

/// Recovery is exact: once every failure is lifted and every instance
/// retried, there are no records and every stream equals the oracle's.
fn recovers(store: &MemoryStore) -> Result<(), TestCaseError> {
    let functions = functions();
    let plan = store.plan(store.published().unwrap()).unwrap();
    let every = plan
        .instances
        .keys()
        .cloned()
        .collect::<std::collections::BTreeSet<_>>();
    let lifted = crate::support::repair::lift(plan, &every);
    let e = Epoch::new(changes(store, &[]))
        .activating(&lifted)
        .retrying(every.clone());
    let (_, n) = epoch(store, &functions, &settings(), e).unwrap();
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

/// Every derived stream readable at `epoch`, one the plan then outputs,
/// with readings there. A removed instance's stream keeps its readings in
/// the store and is not readable.
fn derived(store: &dyn Store, epoch: u64) -> BTreeMap<String, Series> {
    let plan = store.plan(epoch).unwrap();
    plan.outputs()
        .map(|(s, _, _)| (s.to_owned(), stored(store, epoch, s)))
        .filter(|(_, r)| !r.is_empty())
        .collect()
}

/// The dirty rule is sound: outside the bodies of the windows an instance
/// evaluated, what the oracle computes was already stored before the epoch.
fn sound(
    store: &dyn Store,
    plan: &Plan,
    n: u64,
    built: &Evaluated,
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
    fn the_function_law(plan in bounded_prepared_plans(), steps in bounded_steps(6)) {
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
    fn the_maintenance_law(plan in bounded_prepared_plans(), steps in bounded_failing_steps(8)) {
        let store = MemoryStore::new();
        let functions = functions();
        run_history(&store, &functions, &settings(), plan, &steps, Flavor::PLAIN, |_, n, _| {
            check_maintenance(&store, &functions, n).map_err(TestCaseError::fail)
        })?;
        recovers(&store)?;
    }

    /// The same history with random row budgets and thread counts builds the
    /// same epochs, but for the work they took: runs and rows;
    /// templates that tell `-0.0` from `0.0`, failures, and random limits,
    /// included.
    #[test]
    fn runs_are_invisible(
        plan in bounded_plans().prop_map(|p| prepare_with(p, SIGNED)),
        steps in bounded_failing_steps(6),
        budgets in prop::collection::vec((1usize..40, 1usize..5), 7..=7),
        limits in (prop::option::of(1u64..30), prop::option::of(1u64..200), prop::option::of(1u64..30)),
    ) {
        let limits = escapement::repair::Limits {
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
            run_history(&store, &functions(), &settings, plan.clone(), &steps, SIGNED, |_, _, built| {
                builts.push(crate::support::repair::without_work(built.clone()));
                Ok::<(), TestCaseError>(())
            }).unwrap();
            builts
        };
        let reference = one(None);
        for b in &budgets {
            prop_assert_eq!(&one(Some(*b)), &reference, "{:?}", b);
        }
    }

    /// Shared reads are invisible: the same history, with each group's
    /// reads made together in parts of random sizes, builds the same epochs
    /// as with every instance reading alone, down to the rows each read.
    /// Histories delete readings, including the last of a window, write
    /// numbers and text, and leave windows empty; plans read with
    /// lookbacks, Latest roles and overlapping windows, and several
    /// instances of a template share an input.
    #[test]
    fn shared_reads_are_invisible(
        plan in bounded_plans().prop_map(|p| prepare_with(p, SIGNED)),
        steps in bounded_failing_steps(6),
        spans in prop::collection::vec(prop_oneof![1u64..40, 40u64..400, Just(u64::MAX)], 3..=3),
        threads in 1usize..5,
    ) {
        let one = |read_span: u64| {
            let store = MemoryStore::new();
            let mut builts = Vec::new();
            let settings = Settings {
                read_span,
                threads,
                ..settings()
            };
            run_history(&store, &functions(), &settings, plan.clone(), &steps, SIGNED, |_, _, built| {
                builts.push(built.clone());
                Ok::<(), TestCaseError>(())
            }).unwrap();
            builts
        };
        let alone = one(0);
        for span in &spans {
            prop_assert_eq!(&one(*span), &alone, "read_span {}", span);
        }
    }

    /// The same writes in one epoch or in many give the same snapshot.
    #[test]
    fn order_does_not_matter(plan in prepared_plans(), writes in crate::support::repair::writes(12)) {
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
    /// windows nor output rows counted keeps its output. An instance held
    /// behind a redefined input is the exception to the counts: its build
    /// evaluates the windows whose inputs changed since the record's
    /// `reflects`, which include what the last live pass already read.
    #[test]
    fn preview_bounds_what_an_activation_evaluates(plan in bounded_prepared_plans(), steps in bounded_steps(6)) {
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
            explains(&active, &next, &preview)?;
            let (built, n) = history.step(&store, &Step::Activate(edits.clone(), Vec::new())).unwrap();
            retracts_within(&store, &active, &next, &preview, before, n, &built.records)?;
            for (id, p) in &preview.instances {
                // Every window evaluated in the activation's own work lies in
                // its ranges, held or not: a held instance's build may
                // evaluate more, but only after this pass.
                let Some(report) = built.report.instances.get(id) else { continue };
                if p.change == Class::Removed || p.may_change {
                    continue;
                }
                let held = matches!(p.change, Class::Unchanged | Class::Rebound) && built.records.contains_key(id);
                if !held {
                    for anchor in &report.evaluated {
                        prop_assert!(p.calculate.contains(*anchor), "{} evaluated {} outside {:?}", id, anchor, p.calculate);
                    }
                }
            }
            // Potential work downstream: none without a changing input; with
            // one, every window an instance not held evaluates lies in its
            // direct or potential ranges, unless new upstream output makes
            // them uncertain.
            for (id, p) in &preview.instances {
                if !p.may_change {
                    prop_assert_eq!(p.potential.windows, 0, "{} {:?}", id, p);
                    prop_assert!(p.potential.anchors.is_empty(), "{} {:?}", id, p);
                }
                prop_assert!(p.potential.anchors.intersect(&p.calculate).is_empty(), "{} counted twice: {:?}", id, p);
                let Some(report) = built.report.instances.get(id) else { continue };
                let held = matches!(p.change, Class::Unchanged | Class::Rebound) && built.records.contains_key(id);
                if p.change == Class::Removed || held || p.potential.uncertain {
                    continue;
                }
                let covered = p.calculate.union(&p.potential.anchors);
                for anchor in &report.evaluated {
                    prop_assert!(covered.contains(*anchor), "{} evaluated {} outside {:?}", id, anchor, p);
                }
            }
            for (id, p) in preview.instances.iter().filter(|(_, p)| !p.may_change) {
                let Some(report) = built.report.instances.get(id) else { continue };
                if p.change == Class::Removed {
                    continue;
                }
                let held = matches!(p.change, Class::Unchanged | Class::Rebound) && built.records.contains_key(id);
                if !held {
                    prop_assert!(report.evaluated.len() as u64 <= p.windows, "{} evaluated {:?}, preview {:?}", id, report.evaluated, p);
                    prop_assert!(report.input_rows <= p.input_rows, "{} read {}, preview {:?}", id, report.input_rows, p);
                }
                if p.windows == 0 && p.output_rows == 0 {
                    prop_assert_eq!(output_of(&store, &next, id, n), output_of(&store, &next, id, before), "{} changed", id);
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

/// What preview says about each instance agrees with the plans: the
/// reasons with the class, the ranges with the counts, and `affected_by`
/// with `may_change` and the instances read.
fn explains(active: &Plan, next: &Plan, preview: &Preview) -> Result<(), TestCaseError> {
    use escapement::plan::Reason::*;
    let dag = next.validate().unwrap();
    let removed: Vec<&InstanceId> = active
        .instances
        .keys()
        .filter(|id| !next.instances.contains_key(*id))
        .collect();
    for (id, p) in &preview.instances {
        let defines = p
            .reasons
            .iter()
            .any(|r| matches!(r, Function | Window | Roles | Parameters | Outputs));
        let rebinds = p.reasons.iter().any(|r| matches!(r, Bindings | Activity));
        let expected = match p.change {
            Class::Redefined => defines,
            Class::Rebound => !defines && rebinds,
            _ => p.reasons.is_empty(),
        };
        prop_assert!(expected, "{} is {:?} for {:?}", id, p.change, p.reasons);
        prop_assert_eq!(p.windows == 0, p.calculate.is_empty(), "{} {:?}", id, p);
        if let Some(t) = next.templates.get(&id.template)
            && let Anchors::Grid { .. } = t.window.anchors()
            && p.change != Class::Removed
        {
            let anchors: u64 = p
                .calculate
                .iter()
                .map(|i| t.window.anchors_in(*i).unwrap().len())
                .sum();
            prop_assert_eq!(anchors, p.windows, "{} ranges {:?}", id, p.calculate);
        }
        prop_assert_eq!(p.may_change, !p.affected_by.is_empty());
        for upstream in &p.affected_by {
            prop_assert!(
                dag.sources(id).contains(upstream) || removed.contains(&upstream),
                "{} affected by {}, which it does not read",
                id,
                upstream
            );
            let cause = &preview.instances[upstream];
            prop_assert!(
                cause.windows > 0 || cause.output_rows > 0 || cause.may_change,
                "{} affected by unchanged {}",
                id,
                upstream
            );
        }
    }
    Ok(())
}

/// Every output row the activation retracts by leaving an instance's
/// activity bounds, or by removing it, lies in its `retract` ranges.
fn retracts_within(
    store: &MemoryStore,
    active: &Plan,
    next: &Plan,
    preview: &Preview,
    base: u64,
    after: u64,
    held: &RecordChanges,
) -> Result<(), TestCaseError> {
    for (id, p) in &preview.instances {
        let Some(instance) = active.instances.get(id) else {
            continue;
        };
        let window = active.templates[&id.template].window;
        let now = next.instances.get(id).map(|i| i.active);
        // Whether the activation's own work explains what it deleted: not
        // for an instance downstream of a change, or held behind one, whose
        // build continues after this pass.
        let settled = !p.may_change && !held.contains_key(id);
        for stream in instance.outputs.values() {
            let kept = stored(store, after, stream);
            for t in stored(store, base, stream).keys() {
                let Some(owner) = window.owner(*t) else {
                    continue;
                };
                let deleted = settled && !kept.contains_key(t) && !p.calculate.contains(owner);
                if deleted || now.is_none_or(|a| !a.contains(owner)) {
                    prop_assert!(
                        p.retract.contains(owner),
                        "{} retracts {} outside {:?}",
                        id,
                        owner,
                        p.retract
                    );
                }
            }
        }
    }
    Ok(())
}
