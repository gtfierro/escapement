use crate::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{Arc, mpsc},
    thread,
    time::Instant,
};

/// Keys changed in this epoch, by stream. A key may have changed and changed
/// back; consumers compare old and new rows, so extra keys cost only work.
pub(crate) type Delta = BTreeMap<String, BTreeSet<(i64, i64)>>;

pub(crate) fn record(delta: &mut Delta, key: &Key) {
    delta
        .entry(key.stream.clone())
        .or_default()
        .insert((key.time, key.sample));
}

/// The input rows one group's function receives, in evaluation order.
pub(crate) fn group_inputs(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    group: i64,
    limit: usize,
) -> Result<Vec<InputRow>> {
    let (start, end) = op.window.span(group);
    let mut relation = BTreeMap::new();
    for m in declared.iter().filter(|m| m.overlaps(start, end)) {
        let upper = match (end.checked_add(1), m.valid_to) {
            (Some(end), Some(to)) => Some(end.min(to)),
            (end, to) => end.or(to),
        };
        for row in snapshot.range(&m.stream, Some(start.max(m.valid_from)), upper) {
            relation.insert(
                (m.role.clone(), row.key.clone()),
                InputRow {
                    role: m.role.clone(),
                    reading: row,
                    context: m.context.clone(),
                },
            );
            if relation.len() > limit {
                return Err(Error::Capacity(format!("operator {} input rows", op.id)));
            }
        }
    }
    Ok(relation.into_values().collect())
}

/// Inputs valid in a group, including streams with no readings in it.
pub(crate) fn inputs_in_group(
    op: &Operator,
    declared: &[Input],
    group: i64,
) -> Vec<Input> {
    let (start, end) = op.window.span(group);
    declared
        .iter()
        .filter(|m| m.overlaps(start, end))
        .cloned()
        .collect()
}

/// Output streams an activation clears: those of removed and redefined
/// operators, and of new or redefined ones. Unchanged operators keep theirs.
pub(crate) fn cleared_streams(old: Option<&Plan>, new: &Plan) -> BTreeSet<String> {
    let previous: BTreeMap<_, _> = old
        .iter()
        .flat_map(|plan| &plan.operators)
        .map(|op| (&op.id, op))
        .collect();
    let current: BTreeMap<_, _> = new.operators.iter().map(|op| (&op.id, op)).collect();
    let mut cleared = BTreeSet::new();
    // Inputs are not part of a definition: rebinding keeps the outputs and
    // recomputes only the groups whose inputs moved.
    let kept = |a: Option<&&Operator>, b: &Operator| a.is_some_and(|a| crate::plan::same_definition(a, b));
    for op in &new.operators {
        if !kept(previous.get(&op.id), op) {
            cleared.extend(op.outputs.values().cloned());
        }
    }
    for (id, op) in previous {
        if !kept(current.get(id), op) {
            cleared.extend(op.outputs.values().cloned());
        }
    }
    cleared
}

/// The groups an operator must re-evaluate. Data changes affect every group
/// whose span holds a changed input key: one for pointwise and fixed windows,
/// each overlapping one for rolling windows. Changed inputs also affect every
/// group with a row of a rebound stream, and every observed group whose
/// inputs differ, since functions see their inputs even for streams without
/// rows. Existing outputs are observed groups, so a group whose inputs all
/// went away is still evaluated and its outputs retracted. A new or redefined
/// operator has no previous inputs, so all its groups qualify.
///
/// Fails past `limit` groups, checked while the set is built because one
/// rolling reading can affect many.
fn affected_groups(
    old: &Snapshot,
    candidate: &Snapshot,
    op: &Operator,
    previous: &[Input],
    current: &[Input],
    inputs: &Delta,
    limit: usize,
) -> Result<BTreeSet<i64>> {
    let full = || Error::Capacity(format!("operator {} groups", op.id));
    let mut by_stream = BTreeMap::<&str, (Vec<&Input>, Vec<&Input>)>::new();
    for m in previous {
        by_stream.entry(&m.stream).or_default().0.push(m);
    }
    for m in current {
        by_stream.entry(&m.stream).or_default().1.push(m);
    }
    let valid = |members: &(Vec<&Input>, Vec<&Input>), time| {
        members.0.iter().chain(&members.1).any(|m| m.contains(time))
    };
    let mut groups = BTreeSet::new();
    for (stream, members) in &by_stream {
        for &(time, _) in inputs.get(*stream).into_iter().flatten() {
            if valid(members, time) {
                groups.extend(op.window.groups(time)?);
                if groups.len() > limit {
                    return Err(full());
                }
            }
        }
    }
    if previous == current {
        return Ok(groups);
    }
    let mut observed = BTreeSet::new();
    for (stream, members) in &by_stream {
        let rebound = members.0 != members.1;
        for (&(time, _), _) in old
            .rows(stream, None, None)
            .chain(candidate.rows(stream, None, None))
        {
            if valid(members, time) {
                let affected = op.window.groups(time)?;
                if rebound {
                    groups.extend(affected);
                    if groups.len() > limit {
                        return Err(full());
                    }
                } else {
                    observed.extend(affected);
                }
            }
        }
    }
    for stream in op.outputs.values() {
        for (&(time, _), _) in old.rows(stream, None, None) {
            observed.extend(op.window.anchor(time)?);
        }
    }
    for group in observed {
        if inputs_in_group(op, previous, group) != inputs_in_group(op, current, group) {
            groups.insert(group);
            if groups.len() > limit {
                return Err(full());
            }
        }
    }
    Ok(groups)
}

/// The work activating `plan` on `old` starts, without running functions:
/// each operator's affected groups as `evaluate` would find them with no
/// source changes, and which operators read a changed result.
pub(crate) fn preview(old: &Snapshot, plan: Plan, limits: &Limits) -> Result<PlanPreview> {
    let mut candidate = old.clone();
    candidate.set_plan(Arc::new(plan))?;
    let plan = candidate.plan.clone().expect("plan");
    let compiled = candidate.compiled.clone().expect("compiled plan");
    let mut delta = Delta::new();
    let mut cleared = BTreeMap::new();
    for stream in cleared_streams(old.plan.as_deref(), &plan) {
        if let Some(rows) = candidate.streams.remove(&stream) {
            let keys: BTreeSet<_> = rows.keys().copied().collect();
            cleared.insert(stream.clone(), keys.len());
            delta.insert(stream, keys);
        }
    }
    let previous: BTreeMap<&str, (&Operator, &[Input])> = old
        .plan
        .iter()
        .zip(&old.compiled)
        .flat_map(|(plan, compiled)| {
            plan.operators
                .iter()
                .zip(&compiled.inputs)
                .map(|(op, inputs)| (op.id.as_str(), (op, inputs.as_slice())))
        })
        .collect();
    // Streams whose rows the activation changes or may change.
    let mut changing: BTreeSet<&str> = cleared.keys().map(String::as_str).collect();
    let mut operators = Vec::new();
    let mut within_limits = true;
    let mut pending = compiled.indegree.clone();
    let mut ready: VecDeque<_> = (0..pending.len()).filter(|&i| pending[i] == 0).collect();
    while let Some(index) = ready.pop_front() {
        let op = &plan.operators[index];
        let current = &compiled.inputs[index];
        let before = previous.get(op.id.as_str());
        let (change, inputs) = match before {
            None => (OperatorChange::New, &[][..]),
            Some((old_op, _)) if !crate::plan::same_definition(old_op, op) => {
                (OperatorChange::Redefined, &[][..])
            }
            Some((_, inputs)) if *inputs != current.as_slice() => {
                (OperatorChange::Rebound, *inputs)
            }
            Some((_, inputs)) => (OperatorChange::Unchanged, *inputs),
        };
        let read = current
            .iter()
            .chain(before.map(|(_, inputs)| *inputs).into_iter().flatten())
            .map(|m| m.stream.as_str());
        let downstream = read.clone().any(|stream| changing.contains(stream));
        let streams: Delta = read
            .chain(op.outputs.values().map(String::as_str))
            .filter_map(|s| Some((s.to_owned(), delta.get(s)?.clone())))
            .collect();
        let groups = affected_groups(old, &candidate, op, inputs, current, &streams, usize::MAX)?;
        // Read from the published rows: an operator downstream of a cleared
        // one reads its results again once they are recomputed.
        let mut input_rows = 0;
        for &group in &groups {
            input_rows += group_inputs(old, current, op, group, usize::MAX)?.len();
        }
        within_limits &=
            groups.len() <= limits.max_groups_per_operator && input_rows <= limits.max_input_rows;
        if !groups.is_empty() || downstream {
            changing.extend(op.outputs.values().map(String::as_str));
        }
        operators.push(OperatorPreview {
            id: op.id.clone(),
            change,
            groups: groups.len(),
            input_rows,
            cleared_rows: op.outputs.values().filter_map(|s| cleared.get(s)).sum(),
            downstream,
        });
        for &child in &compiled.children[index] {
            pending[child] -= 1;
            if pending[child] == 0 {
                ready.push_back(child);
            }
        }
    }
    let removed = previous
        .iter()
        .filter(|(id, _)| !compiled.index.contains_key(**id))
        .map(|(id, (op, _))| RemovedOperator {
            id: (*id).to_owned(),
            retracted_rows: op.outputs.values().filter_map(|s| cleared.get(s)).sum(),
        })
        .collect();
    Ok(PlanPreview {
        plan_id: plan.id.clone(),
        epoch: old.epoch,
        operators,
        removed,
        within_limits,
    })
}

struct TaskResult {
    streams: Snapshot,
    changed: Delta,
    execution: Execution,
    elapsed_ms: f64,
    input_rows: usize,
}

fn evaluate_node(
    old: &Snapshot,
    candidate: &Snapshot,
    index: usize,
    inputs: &Delta,
    executor: &dyn Executor,
    limits: &Limits,
) -> Result<TaskResult> {
    let started = Instant::now();
    let plan = candidate.plan.as_ref().expect("active plan");
    let compiled = candidate.compiled.as_ref().expect("compiled plan");
    let op = &plan.operators[index];
    let current = &compiled.inputs[index];
    // An operator whose definition is unchanged from the previous plan diffs its inputs;
    // a new or redefined one starts from none, which rebuilds it.
    let previous = old
        .plan
        .as_ref()
        .zip(old.compiled.as_ref())
        .and_then(|(plan, compiled)| {
            let old_index = *compiled.index.get(&op.id)?;
            crate::plan::same_definition(&plan.operators[old_index], op)
                .then(|| compiled.inputs[old_index].as_slice())
        })
        .unwrap_or_default();
    let groups = affected_groups(
        old,
        candidate,
        op,
        previous,
        current,
        inputs,
        limits.max_groups_per_operator,
    )?;
    let mut staged = Snapshot::default();
    for stream in op.outputs.values() {
        staged.streams.insert(
            stream.clone(),
            candidate.streams.get(stream).cloned().unwrap_or_default(),
        );
    }
    // Outputs an activation cleared count as changed, alongside new writes.
    let mut changed: Delta = op
        .outputs
        .values()
        .filter_map(|stream| Some((stream.clone(), inputs.get(stream)?.clone())))
        .collect();
    let mut input_count = 0;
    let mut inputs = Vec::with_capacity(groups.len());
    for &group in &groups {
        let rows = group_inputs(candidate, current, op, group, limits.max_input_rows)?;
        input_count += rows.len();
        if input_count > limits.max_input_rows {
            return Err(Error::Capacity(format!("operator {} input rows", op.id)));
        }
        inputs.push(GroupInput {
            epoch: candidate.epoch,
            applied_through: candidate.applied,
            plan_id: plan.id.clone(),
            group,
            rows,
            inputs: inputs_in_group(op, current, group),
        });
    }
    // All of the operator's groups go to the executor at once, so a Python
    // function pays process startup and import once per epoch, not per group.
    let outputs = executor.evaluate_groups(op, &inputs)?;
    if outputs.len() != inputs.len() {
        return Err(invalid(format!(
            "{} returned the wrong number of groups",
            op.id
        )));
    }
    let mut output_count = 0;
    for (input, output) in inputs.iter().zip(outputs) {
        let group = input.group;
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
                .rows(stream, Some(group), group.checked_add(1))
                .map(|(&(time, sample), row)| {
                    let key = Key {
                        stream: stream.clone(),
                        time,
                        sample,
                    };
                    (key, row.data.clone())
                })
                .collect();
            for (key, data) in previous {
                if replacement.get(&key) != Some(&data) {
                    staged.delete(&key);
                    record(&mut changed, &key);
                }
            }
            for (key, data) in replacement {
                if staged.row(&key).is_none_or(|row| row.data != data) {
                    // A rebuilt but unchanged row keeps its material revision,
                    // matching the durable relation and avoiding fictitious lineage.
                    let revision = old
                        .row(&key)
                        .filter(|row| row.data == data)
                        .map_or(candidate.epoch, |row| row.revision);
                    record(&mut changed, &key);
                    staged.put(Reading {
                        key,
                        data,
                        revision,
                    });
                }
            }
        }
    }
    let changed_rows = changes(old, &staged, &changed).len();
    Ok(TaskResult {
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        input_rows: input_count,
        streams: staged,
        changed,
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
    /// Every key changed in the epoch, sources and outputs alike.
    pub delta: Delta,
    pub executions: Vec<Execution>,
    pub peak_workers: usize,
    pub operator_ms: BTreeMap<String, f64>,
    pub operator_input_rows: BTreeMap<String, usize>,
}

/// Evaluates the active plan's operators in dependency order, in parallel.
/// `delta` holds the keys the epoch's requests and activation changed; each
/// operator sees the changes of its inputs, including same-epoch upstream ones.
pub(crate) fn evaluate(
    old: &Snapshot,
    mut candidate: Snapshot,
    mut delta: Delta,
    executor: &Arc<dyn Executor>,
    limits: &Limits,
) -> Result<Evaluation> {
    let (Some(plan), Some(compiled)) = (candidate.plan.clone(), candidate.compiled.clone()) else {
        return Ok(Evaluation {
            snapshot: candidate,
            delta,
            executions: Vec::new(),
            peak_workers: 0,
            operator_ms: BTreeMap::new(),
            operator_input_rows: BTreeMap::new(),
        });
    };
    let mut pending = compiled.indegree.clone();
    let mut ready: VecDeque<_> = pending
        .iter()
        .enumerate()
        .filter_map(|(i, count)| (*count == 0).then_some(i))
        .collect();
    let (sender, receiver) = mpsc::channel();
    let mut executions = Vec::new();
    let mut peak = 0;
    let mut operator_ms = BTreeMap::new();
    let mut operator_input_rows = BTreeMap::new();
    thread::scope(|scope| -> Result<()> {
        let mut running = 0;
        let mut completed = 0;
        let mut failure = None;
        while completed < plan.operators.len() {
            while failure.is_none() && running < limits.workers && !ready.is_empty() {
                let index = ready.pop_front().expect("ready task");
                let op = &plan.operators[index];
                // Changes to the streams this operator reads now or read under
                // the previous plan, and to its own (possibly cleared) outputs.
                let previous = old
                    .compiled
                    .as_ref()
                    .and_then(|c| c.index.get(&op.id).map(|&i| c.inputs[i].as_slice()));
                let streams = compiled.inputs[index]
                    .iter()
                    .chain(previous.into_iter().flatten())
                    .map(|m| &m.stream)
                    .chain(op.outputs.values());
                let inputs: Delta = streams
                    .filter_map(|s| Some((s.clone(), delta.get(s)?.clone())))
                    .collect();
                let frozen = candidate.clone();
                let sender = sender.clone();
                let executor = executor.clone();
                scope.spawn(move || {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        evaluate_node(old, &frozen, index, &inputs, executor.as_ref(), limits)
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
                    operator_input_rows.insert(plan.operators[index].id.clone(), result.input_rows);
                    for (stream, rows) in result.streams.streams {
                        candidate.streams.insert(stream, rows);
                    }
                    for (stream, keys) in result.changed {
                        delta.entry(stream).or_default().extend(keys);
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
        delta,
        executions,
        peak_workers: peak,
        operator_ms,
        operator_input_rows,
    })
}

/// Signed changes between `old` and `new` at the `delta` keys, in stream and
/// key order: a key's retraction precedes its insertion.
pub(crate) fn changes(old: &Snapshot, new: &Snapshot, delta: &Delta) -> Vec<Change> {
    let mut changes = Vec::new();
    for (stream, keys) in delta {
        for &(time, sample) in keys {
            let key = Key {
                stream: stream.clone(),
                time,
                sample,
            };
            let before = old.row(&key);
            let after = new.row(&key);
            if before.map(|r| &r.data) == after.map(|r| &r.data) {
                continue;
            }
            for (weight, row) in [(-1, before), (1, after)] {
                if let Some(row) = row {
                    changes.push(Change {
                        epoch: new.epoch,
                        ordinal: changes.len() as u64,
                        weight,
                        row: row.reading(stream, (time, sample)),
                    });
                }
            }
        }
    }
    changes
}
