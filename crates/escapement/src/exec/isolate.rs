//! Evaluating a run and turning a whole-run failure into a per-instance
//! `Outcome::Failed`.

use crate::exec::{Attempt, Executor, Outcome, Result, Run, RunResult, output_batch};
use std::collections::{BTreeMap, BTreeSet};

/// Evaluates `run` once. A whole-run failure (crash, timeout, output limit,
/// or module load error) is reported as `Outcome::Failed` for each instance
/// in `run`, naming all of its windows in `run`.
///
/// Nothing is retried: whether a timeout or a crash is tried again is the
/// caller's rule.
pub fn run(executor: &dyn Executor, run: &Run) -> Result<RunResult> {
    let failure = match executor.evaluate(run)? {
        Attempt::Finished(result) => return Ok(result),
        Attempt::Failed(failure) => failure,
    };
    let mut by_instance: BTreeMap<String, BTreeSet<_>> = BTreeMap::new();
    for w in &run.windows {
        by_instance
            .entry(w.instance.clone())
            .or_default()
            .insert(w.anchor);
    }
    let instances = by_instance
        .into_iter()
        .map(|(instance, windows)| {
            let outcome = Outcome::Failed {
                failure: failure.clone(),
                windows: windows.into_iter().collect(),
            };
            (instance, outcome)
        })
        .collect();
    Ok(RunResult {
        outputs: output_batch(&[]),
        instances,
    })
}
