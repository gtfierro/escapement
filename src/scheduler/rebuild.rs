//! Streaming discovery and output for a full activation of independent windows.
use super::*;
use crate::store::stage::StreamWriter;
use std::{cmp::Reverse, collections::BinaryHeap};

/// A full rebuild can stream groups in event-time order. Ordinary incremental
/// and sequential operators continue to use the affected-group scheduler.
pub(super) fn eligible(old: &Snapshot, op: &Operator) -> bool {
    op.cached.is_none()
        && !op.function.is_sequential()
        && matches!(op.window, Window::Pointwise | Window::Fixed { .. })
        && !old
            .plan
            .as_ref()
            .zip(old.compiled.as_ref())
            .and_then(|(plan, compiled)| {
                compiled
                    .index
                    .get(&op.id)
                    .map(|&index| &plan.operators[index])
            })
            .is_some_and(|prior| crate::plan::same_definition(prior, op))
}

pub(crate) fn refresh(
    snapshot: &Snapshot,
    index: usize,
    executor: &dyn Executor,
    limits: &Limits,
    staging: &Staging,
) -> Result<Vec<StagedBlock>> {
    let plan = snapshot.plan.as_ref().expect("cached plan");
    let compiled = snapshot.compiled.as_ref().expect("compiled cached plan");
    evaluate_node(
        &Snapshot::default(),
        snapshot,
        &plan.operators[index],
        &compiled.inputs[index],
        EvaluationContext {
            executor,
            limits,
            progress: &EpochProgress::default(),
        },
        staging,
    )
    .map(|result| result.files)
}

type GroupStream<'a> = Box<dyn Iterator<Item = Result<i64>> + 'a>;

fn groups<'a>(
    old: &'a Snapshot,
    candidate: &'a Snapshot,
    op: &'a Operator,
    declared: &'a [Input],
) -> Result<impl Iterator<Item = Result<i64>> + 'a> {
    let mut streams: Vec<GroupStream<'a>> = Vec::new();
    for input in declared.iter().filter(|input| driving(op, input)) {
        for snapshot in [old, candidate] {
            let slots = snapshot.slots(&input.stream, Some(input.valid_from), input.valid_to);
            streams.push(Box::new(slots.map(|slot| {
                Ok(op.window.groups(slot?.0)?.next().expect("one group"))
            })));
        }
    }
    let stale = old.failures.contains_key(&op.id);
    for stream in op.outputs.values() {
        let slots = old.slots(stream, None, None);
        streams.push(Box::new(slots.filter_map(move |slot| {
            match slot.and_then(|slot| op.window.anchor(slot.0)) {
                Ok(Some(group)) if stale || !inputs_in_group(op, declared, group).is_empty() => {
                    Some(Ok(group))
                }
                Ok(_) => None,
                Err(error) => Some(Err(error)),
            }
        })));
    }
    let mut heads = BinaryHeap::new();
    for (index, stream) in streams.iter_mut().enumerate() {
        if let Some(group) = stream.next().transpose()? {
            heads.push(Reverse((group, index)));
        }
    }
    Ok(std::iter::from_fn(move || {
        let group = heads.peek()?.0.0;
        while heads.peek().is_some_and(|head| head.0.0 == group) {
            let Reverse((_, index)) = heads.pop().expect("group at head");
            match streams[index].next().transpose() {
                Ok(Some(next)) => heads.push(Reverse((next, index))),
                Ok(None) => {}
                Err(error) => return Some(Err(error)),
            }
        }
        Some(Ok(group))
    }))
}

pub(super) fn task(
    old: &Snapshot,
    candidate: &Snapshot,
    index: usize,
    context: EvaluationContext<'_>,
    staging: &Staging,
) -> Result<TaskResult> {
    let started = Instant::now();
    let plan = candidate.plan.as_ref().expect("active plan");
    let compiled = candidate.compiled.as_ref().expect("compiled plan");
    let op = &plan.operators[index];
    let result = evaluate_node(
        old,
        candidate,
        op,
        &compiled.inputs[index],
        context,
        staging,
    )?;
    Ok(TaskResult {
        streams: Snapshot::default(),
        changed: Delta::new(),
        execution: Execution {
            operator: op.id.clone(),
            version: op.version.clone(),
            groups: result.groups,
            changed_rows: result.files.iter().map(|file| file.changes).sum(),
        },
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        input_rows: result.input_rows,
        timings: None,
        staged: result.files,
    })
}

struct Rebuilt {
    files: Vec<StagedBlock>,
    groups: usize,
    input_rows: usize,
}

fn evaluate_node(
    old: &Snapshot,
    candidate: &Snapshot,
    op: &Operator,
    declared: &[Input],
    context: EvaluationContext<'_>,
    staging: &Staging,
) -> Result<Rebuilt> {
    let mut writers: BTreeMap<_, _> = op
        .outputs
        .iter()
        .map(|(port, stream)| {
            (
                port.as_str(),
                StreamWriter::new(staging, stream, candidate.epoch, old.streams.get(stream)),
            )
        })
        .collect();
    let plan_id = &candidate.plan.as_ref().expect("active plan").id;
    let mut inputs = Vec::new();
    let mut batch_rows = 0;
    let mut result = Rebuilt {
        files: Vec::new(),
        groups: 0,
        input_rows: 0,
    };
    let limits = context.limits;
    let batch_groups = limits.max_groups_per_operator.min(MAX_RUN);
    let batch_input = limits.max_input_rows.min(RUN_ROWS);
    let flush = |inputs: &mut Vec<_>, writers: &mut BTreeMap<_, _>| -> Result<()> {
        let outputs = context.executor.evaluate_groups(op, inputs)?;
        if outputs.len() != inputs.len() {
            return Err(invalid(format!(
                "{} returned the wrong number of groups",
                op.id
            )));
        }
        for (input, output) in inputs.iter().zip(outputs) {
            write_group(op, writers, input.group, output, limits.max_output_rows)?;
        }
        context.progress.update(&op.id, |status| {
            status.groups_evaluated += inputs.len();
            status.last_group = inputs.last().map(|input| input.group);
        });
        inputs.clear();
        Ok(())
    };
    for group in groups(old, candidate, op, declared)? {
        let group = group?;
        if batch_groups == 0 {
            return Err(Error::Capacity(format!("operator {} groups", op.id)));
        }
        result.groups += 1;
        context
            .progress
            .update(&op.id, |status| status.groups_found = result.groups);
        let rows = group_inputs(candidate, declared, op, group, limits.max_input_rows)?;
        if !inputs.is_empty()
            && (inputs.len() >= batch_groups || batch_rows + rows.len() > batch_input)
        {
            flush(&mut inputs, &mut writers)?;
            batch_rows = 0;
        }
        batch_rows += rows.len();
        result.input_rows += rows.len();
        inputs.push(GroupInput {
            epoch: candidate.epoch,
            applied_through: candidate.applied,
            plan_id: plan_id.to_owned(),
            group,
            rows,
            inputs: inputs_in_group(op, declared, group),
            previous: None,
        });
    }
    if !inputs.is_empty() {
        flush(&mut inputs, &mut writers)?;
    }
    for writer in writers.into_values() {
        result.files.extend(writer.finish()?);
    }
    Ok(result)
}

fn write_group(
    op: &Operator,
    writers: &mut BTreeMap<&str, StreamWriter<'_>>,
    group: i64,
    output: Output,
    limit: usize,
) -> Result<()> {
    if output.keys().ne(op.outputs.keys()) {
        return Err(invalid(format!("{} returned wrong ports", op.id)));
    }
    if output.values().map(Vec::len).sum::<usize>() > limit {
        return Err(Error::Capacity(format!(
            "operator {} output rows for one group",
            op.id
        )));
    }
    for (port, mut rows) in output {
        rows.sort_unstable_by_key(|row| row.sample);
        if rows.windows(2).any(|pair| pair[0].sample == pair[1].sample) {
            return Err(invalid("duplicate output key"));
        }
        for row in rows {
            if row.time != group || !row.data.value.is_finite() {
                return Err(invalid(
                    "output must be finite and anchored at its group timestamp",
                ));
            }
            writers
                .get_mut(port.as_str())
                .expect("validated output port")
                .put((row.time, row.sample), row.data)?;
        }
    }
    Ok(())
}
