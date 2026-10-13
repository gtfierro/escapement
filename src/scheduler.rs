use crate::{
    plan::{bindings, compile},
    *,
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, mpsc},
    thread,
    time::Instant,
};

type InputKey = (String, Key);
type InputRelation = BTreeMap<InputKey, InputRow>;

fn selected(
    snapshot: &Snapshot,
    memberships: &[Membership],
    op: &Operator,
    limit: usize,
) -> Result<InputRelation> {
    let mut relation = BTreeMap::new();
    for m in memberships {
        if let Some(rows) = snapshot.streams.get(&m.stream) {
            let end = m.valid_to.map_or(std::ops::Bound::Unbounded, |t| {
                std::ops::Bound::Excluded((t, i64::MIN))
            });
            for (_, row) in rows.range((std::ops::Bound::Included((m.valid_from, i64::MIN)), end)) {
                relation.insert(
                    (m.role.clone(), row.key.clone()),
                    InputRow {
                        role: m.role.clone(),
                        reading: row.clone(),
                        context: m.context.clone(),
                    },
                );
                if relation.len() > limit {
                    return Err(Error::Capacity(format!("operator {} input rows", op.id)));
                }
            }
        }
    }
    Ok(relation)
}

/// The input rows one group's function receives, in evaluation order.
pub(crate) fn group_rows(
    snapshot: &Snapshot,
    memberships: &[Membership],
    op: &Operator,
    group: i64,
    limit: usize,
) -> Result<Vec<InputRow>> {
    let mut rows = Vec::new();
    for row in selected(snapshot, memberships, op, limit)?.into_values() {
        if op.window.group(row.reading.key.time)? == group {
            rows.push(row);
        }
    }
    Ok(rows)
}

/// Memberships overlapping a group, including streams with no readings in it.
pub(crate) fn group_memberships(
    op: &Operator,
    memberships: &[Membership],
    group: i64,
) -> Vec<Membership> {
    memberships
        .iter()
        .filter(|m| match op.window {
            Window::Pointwise => m.contains(group),
            Window::Fixed { width_ns, .. } => {
                m.valid_from < group + width_ns && m.valid_to.is_none_or(|end| group < end)
            }
        })
        .cloned()
        .collect()
}

/// Inclusive event-time range of a group. Window::group checked the end fits.
pub(crate) fn group_span(window: &Window, group: i64) -> (i64, i64) {
    match *window {
        Window::Pointwise => (group, group),
        Window::Fixed { width_ns, .. } => (group, group + (width_ns - 1)),
    }
}

fn same_input(a: Option<&InputRow>, b: Option<&InputRow>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a.reading.data == b.reading.data && a.context == b.context,
        _ => false,
    }
}

/// Operators an activation must rebuild (new or redefined) and the streams it
/// clears first: their outputs, and those of removed or redefined operators.
/// Operators kept unchanged evaluate incrementally, even if memberships moved.
pub(crate) fn activation_changes(
    old: Option<&Plan>,
    new: &Plan,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let previous: BTreeMap<_, _> = old
        .iter()
        .flat_map(|plan| &plan.operators)
        .map(|op| (&op.id, op))
        .collect();
    let current: BTreeMap<_, _> = new.operators.iter().map(|op| (&op.id, op)).collect();
    let mut rebuilt = BTreeSet::new();
    let mut cleared = BTreeSet::new();
    for op in &new.operators {
        if previous.get(&op.id) != Some(&op) {
            rebuilt.insert(op.id.clone());
            cleared.extend(op.outputs.values().cloned());
        }
    }
    for (id, op) in previous {
        if current.get(id) != Some(&op) {
            cleared.extend(op.outputs.values().cloned());
        }
    }
    (rebuilt, cleared)
}

struct TaskResult {
    streams: Snapshot,
    execution: Execution,
    elapsed_ms: f64,
}

fn evaluate_node(
    old: &Snapshot,
    candidate: &Snapshot,
    op: &Operator,
    executor: &dyn Executor,
    rebuild: bool,
    limits: &Limits,
) -> Result<TaskResult> {
    let started = Instant::now();
    let plan = candidate.plan.as_ref().expect("active plan");
    let memberships = bindings(plan, op);
    // A kept operator compares old and new bindings: an activation that only
    // moves memberships recomputes just the groups whose inputs they change.
    let previous = if rebuild {
        Vec::new()
    } else {
        bindings(old.plan.as_ref().expect("kept operator has a plan"), op)
    };
    let rebound = !rebuild && previous != memberships;
    let unchanged = !rebuild
        && !rebound
        && memberships.iter().all(|m| {
            match (old.streams.get(&m.stream), candidate.streams.get(&m.stream)) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
        });
    let new_inputs = if unchanged {
        BTreeMap::new()
    } else {
        selected(candidate, &memberships, op, limits.max_input_rows)?
    };
    // Rebuild uses every observed group and all previous output keys. Incremental
    // evaluation compares complete old/new selected rows, ignoring storage revisions.
    let old_inputs = if rebuild || unchanged {
        BTreeMap::new()
    } else {
        selected(old, &previous, op, limits.max_input_rows)?
    };
    let mut groups = BTreeSet::new();
    for key in old_inputs.keys().chain(new_inputs.keys()) {
        if rebuild || !same_input(old_inputs.get(key), new_inputs.get(key)) {
            groups.insert(op.window.group(key.1.time)?);
        }
    }
    if rebuild || rebound {
        // Functions also see memberships of streams without rows, so a rebinding
        // re-evaluates groups with inputs or outputs whose memberships changed.
        let mut observed = BTreeSet::new();
        for stream in op.outputs.values() {
            for row in old.readings(stream) {
                observed.insert(op.window.group(row.key.time)?);
            }
        }
        for key in old_inputs.keys().chain(new_inputs.keys()) {
            observed.insert(op.window.group(key.1.time)?);
        }
        for group in observed {
            if rebuild
                || group_memberships(op, &previous, group)
                    != group_memberships(op, &memberships, group)
            {
                groups.insert(group);
            }
        }
    }
    if groups.len() > limits.max_groups_per_operator {
        return Err(Error::Capacity(format!("operator {} groups", op.id)));
    }
    let mut by_group: BTreeMap<i64, Vec<InputRow>> =
        groups.iter().map(|&g| (g, Vec::new())).collect();
    for row in new_inputs.into_values() {
        let group = op.window.group(row.reading.key.time)?;
        if let Some(rows) = by_group.get_mut(&group) {
            rows.push(row);
        }
    }
    let mut staged = Snapshot::default();
    for stream in op.outputs.values() {
        staged.streams.insert(
            stream.clone(),
            candidate.streams.get(stream).cloned().unwrap_or_default(),
        );
    }
    let mut output_count = 0;
    for (group, rows) in by_group {
        let in_group = group_memberships(op, &memberships, group);
        let input = GroupInput {
            epoch: candidate.epoch,
            applied_through: candidate.applied,
            plan_id: plan.id.clone(),
            group,
            rows,
            memberships: in_group,
        };
        let output = executor.evaluate(op, &input)?;
        if output.keys().ne(op.outputs.keys()) {
            return Err(invalid(format!("{} returned wrong ports", op.id)));
        }
        for (port, rows) in output {
            output_count += rows.len();
            if output_count > limits.max_output_rows {
                return Err(Error::Capacity(format!("operator {} output rows", op.id)));
            }
            let stream = &op.outputs[&port];
            let mut replacement = BTreeMap::new();
            for row in rows {
                if row.time != group || !row.data.value.is_finite() {
                    return Err(invalid(
                        "output must be finite and anchored at its group timestamp",
                    ));
                }
                let key = Key {
                    stream: stream.clone(),
                    time: row.time,
                    sample: row.sample,
                };
                if replacement.insert(key, row.data).is_some() {
                    return Err(invalid("duplicate output key"));
                }
            }
            let previous: Vec<_> = staged
                .streams
                .get(stream)
                .expect("owned stream")
                .range((group, i64::MIN)..=(group, i64::MAX))
                .map(|(_, row)| row.clone())
                .collect();
            for row in &previous {
                if replacement.get(&row.key) != Some(&row.data) {
                    staged.delete(&row.key);
                }
            }
            for (key, data) in replacement {
                if staged.get(&key).is_none_or(|old| old.data != data) {
                    // A rebuilt but unchanged row keeps its material revision,
                    // matching the durable relation and avoiding fictitious lineage.
                    let revision = old
                        .get(&key)
                        .filter(|r| r.data == data)
                        .map_or(candidate.epoch, |r| r.revision);
                    staged.put(Reading {
                        key,
                        data,
                        revision,
                    });
                }
            }
        }
    }
    let previous = Snapshot {
        streams: op
            .outputs
            .values()
            .filter_map(|stream| {
                old.streams
                    .get(stream)
                    .map(|rows| (stream.clone(), rows.clone()))
            })
            .collect(),
        ..Snapshot::default()
    };
    let changed_rows = diff(&previous, &staged).len();
    Ok(TaskResult {
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        streams: staged,
        execution: Execution {
            operator: op.id.clone(),
            version: op.version.clone(),
            groups: groups.len(),
            changed_rows,
        },
    })
}

pub(crate) struct Evaluation {
    pub snapshot: Snapshot,
    pub executions: Vec<Execution>,
    pub peak_workers: usize,
    pub operator_ms: BTreeMap<String, f64>,
}

pub(crate) fn evaluate(
    old: &Snapshot,
    mut candidate: Snapshot,
    executor: &Arc<dyn Executor>,
    rebuilt: &BTreeSet<String>,
    limits: &Limits,
) -> Result<Evaluation> {
    let Some(plan) = candidate.plan.clone() else {
        return Ok(Evaluation {
            snapshot: candidate,
            executions: Vec::new(),
            peak_workers: 0,
            operator_ms: BTreeMap::new(),
        });
    };
    let compiled = compile(&plan)?;
    let mut pending: Vec<_> = compiled.parents.iter().map(BTreeSet::len).collect();
    let mut ready: VecDeque<_> = pending
        .iter()
        .enumerate()
        .filter_map(|(i, count)| (*count == 0).then_some(i))
        .collect();
    let (sender, receiver) = mpsc::channel();
    let mut executions = Vec::new();
    let mut peak = 0;
    let mut operator_ms = BTreeMap::new();
    thread::scope(|scope| -> Result<()> {
        let mut running = 0;
        let mut completed = 0;
        let mut failure = None;
        while completed < plan.operators.len() {
            while failure.is_none() && running < limits.workers && !ready.is_empty() {
                let index = ready.pop_front().expect("ready task");
                let op = &plan.operators[index];
                let frozen = candidate.clone();
                let sender = sender.clone();
                let executor = executor.clone();
                let rebuild = rebuilt.contains(&op.id);
                scope.spawn(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        evaluate_node(old, &frozen, op, executor.as_ref(), rebuild, limits)
                    }))
                    .unwrap_or_else(|_| {
                        Err(Error::Execution(format!("operator {} panicked", op.id)))
                    });
                    let _ = sender.send((index, result));
                });
                running += 1;
                peak = peak.max(running);
            }
            if running == 0 {
                break;
            }
            let (index, result) = receiver
                .recv()
                .map_err(|_| Error::Execution("worker channel closed".into()))?;
            running -= 1;
            completed += 1;
            match result {
                Ok(result) if failure.is_none() => {
                    operator_ms.insert(plan.operators[index].id.clone(), result.elapsed_ms);
                    for (stream, rows) in result.streams.streams {
                        candidate.streams.insert(stream, rows);
                    }
                    executions.push(result.execution);
                    // Completion, including zero delta, releases every dependent node.
                    for &child in &compiled.children[index] {
                        pending[child] -= 1;
                        if pending[child] == 0 {
                            ready.push_back(child);
                        }
                    }
                }
                Ok(_) => {}
                Err(error) => {
                    if failure.is_none() {
                        failure = Some(error);
                    }
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if completed != plan.operators.len() {
            return Err(invalid("scheduler did not finish the DAG"));
        }
        Ok(())
    })?;
    executions.sort_by(|a, b| a.operator.cmp(&b.operator));
    Ok(Evaluation {
        snapshot: candidate,
        executions,
        peak_workers: peak,
        operator_ms,
    })
}

pub(crate) fn diff(old: &Snapshot, new: &Snapshot) -> Vec<Change> {
    let streams: BTreeSet<_> = old.streams.keys().chain(new.streams.keys()).collect();
    let mut changes = Vec::new();
    let empty = BTreeMap::new();
    for stream in streams {
        let a = old.streams.get(stream);
        let b = new.streams.get(stream);
        if matches!((a,b), (Some(a),Some(b)) if Arc::ptr_eq(a,b)) {
            continue;
        }
        let a = a.map(Arc::as_ref).unwrap_or(&empty);
        let b = b.map(Arc::as_ref).unwrap_or(&empty);
        let keys: BTreeSet<_> = a.keys().chain(b.keys()).collect();
        for key in keys {
            let before = a.get(key);
            let after = b.get(key);
            if before.map(|r| &r.data) == after.map(|r| &r.data) {
                continue;
            }
            if let Some(row) = before {
                changes.push(Change {
                    epoch: new.epoch,
                    ordinal: changes.len() as u64,
                    weight: -1,
                    row: row.clone(),
                });
            }
            if let Some(row) = after {
                changes.push(Change {
                    epoch: new.epoch,
                    ordinal: changes.len() as u64,
                    weight: 1,
                    row: row.clone(),
                });
            }
        }
    }
    changes
}
