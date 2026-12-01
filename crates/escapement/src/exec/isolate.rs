//! Isolating the instances that fail a run whole.

use crate::exec::{
    Attempt, Executor, FailureKind, Outcome, Result, Run, RunResult, input_batch, input_rows,
    output_batch, output_rows,
};
use std::collections::{BTreeMap, BTreeSet};

/// Evaluates `run`, isolating the instances that fail it whole.
///
/// A failure the function's adapter can pin on one instance is that
/// instance's, and the others carry on. A failure of the whole run (a
/// crash, a timeout, the output limit, a vectorized call that raised)
/// cannot be pinned, so the run's instances are split in two halves and
/// each half run again, recursively, until each failure is down to one
/// instance. That instance is `Failed` with every window it had in the
/// run; the others keep their results. With `f` failing instances of `n`,
/// that is at most `1 + 2 f ⌈log2 n⌉` evaluations. A module that does not
/// load fails every instance at once.
///
/// Nothing is retried: whether a timeout or a crash is tried again is the
/// caller's rule.
pub fn run(executor: &dyn Executor, run: &Run) -> Result<RunResult> {
    // Evaluate once up front rather than pre-validating `run` here; the
    // executor itself validates via `Prepared::new`, so the happy path avoids
    // unpacking and indexing every run twice.
    let failure = match executor.evaluate(run)? {
        Attempt::Finished(result) => return Ok(result),
        Attempt::Failed(failure) => failure,
    };
    let instances: Vec<String> = run
        .windows
        .iter()
        .map(|w| w.instance.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    split(executor, run, &instances, failure)
}

fn isolate(executor: &dyn Executor, run: &Run, instances: &[String]) -> Result<RunResult> {
    let failure = match executor.evaluate(run)? {
        Attempt::Finished(result) => return Ok(result),
        Attempt::Failed(failure) => failure,
    };
    split(executor, run, instances, failure)
}

fn split(
    executor: &dyn Executor,
    run: &Run,
    instances: &[String],
    failure: crate::exec::Failure,
) -> Result<RunResult> {
    // A module that does not load fails every instance alike: splitting the
    // run would only fail each half the same way.
    if instances.len() == 1 || failure.kind == FailureKind::Load {
        let instances = instances
            .iter()
            .map(|instance| {
                let windows = run
                    .windows
                    .iter()
                    .filter(|w| &w.instance == instance)
                    .map(|w| w.anchor)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect();
                let failure = failure.clone();
                (instance.clone(), Outcome::Failed { failure, windows })
            })
            .collect();
        return Ok(RunResult {
            outputs: output_batch(&[]),
            instances,
        });
    }
    let (left, right) = instances.split_at(instances.len().div_ceil(2));
    let mut outputs = Vec::new();
    let mut outcomes = BTreeMap::new();
    for half in [left, right] {
        let part = subrun(run, half)?;
        let result = isolate(executor, &part, half)?;
        outputs.extend(result.rows());
        outcomes.extend(result.instances);
    }
    outputs.sort_by(|a, b| (&a.instance, &a.port, a.time).cmp(&(&b.instance, &b.port, b.time)));
    Ok(RunResult {
        outputs: output_batch(&outputs),
        instances: outcomes,
    })
}

/// The part of `run` for `instances`.
fn subrun<'a>(run: &Run<'a>, instances: &[String]) -> Result<Run<'a>> {
    let keep: BTreeSet<&str> = instances.iter().map(String::as_str).collect();
    let rows: Vec<_> = input_rows(&run.rows)?
        .into_iter()
        .filter(|r| keep.contains(r.instance.as_str()))
        .collect();
    let stored: Vec<_> = output_rows(&run.stored)?
        .into_iter()
        .filter(|r| keep.contains(r.instance.as_str()))
        .collect();
    Ok(Run {
        context: run.context,
        windows: run
            .windows
            .iter()
            .filter(|w| keep.contains(w.instance.as_str()))
            .cloned()
            .collect(),
        rows: input_batch(&rows),
        stored: output_batch(&stored),
    })
}
