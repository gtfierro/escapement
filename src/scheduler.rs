use crate::store::{
    archive::SealedBlock,
    stage::{StagedBlock, Staging},
};
use crate::*;
use rayon::prelude::*;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Instant,
};
pub(crate) mod rebuild;

/// Keys changed in this epoch, by stream. A key may have changed and changed
/// back; consumers compare old and new rows, so extra keys cost only work.
pub(crate) type Delta = BTreeMap<String, BTreeSet<(i64, i64)>>;

#[derive(Default)]
pub(crate) struct EpochProgress {
    active: Mutex<Option<(Instant, ActiveEpoch)>>,
}

impl EpochProgress {
    pub fn begin(&self, epoch: u64, started: Instant) -> ProgressGuard<'_> {
        *self.active.lock().unwrap_or_else(PoisonError::into_inner) = Some((
            started,
            ActiveEpoch {
                epoch,
                elapsed_ms: 0,
                operators: BTreeMap::new(),
            },
        ));
        ProgressGuard(self)
    }

    pub fn snapshot(&self) -> Option<ActiveEpoch> {
        let state = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        let (started, progress) = state.as_ref()?;
        let mut progress = progress.clone();
        progress.elapsed_ms = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
        Some(progress)
    }

    fn plan(&self, plan: &Plan) {
        let operators = plan
            .operators
            .iter()
            .map(|op| {
                (
                    op.id.clone(),
                    OperatorProgress {
                        phase: OperatorPhase::Waiting,
                        groups_found: 0,
                        groups_evaluated: 0,
                        last_group: None,
                    },
                )
            })
            .collect();
        if let Some((_, epoch)) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            epoch.operators = operators;
        }
    }

    fn update(&self, id: &str, update: impl FnOnce(&mut OperatorProgress)) {
        if let Some((_, epoch)) = self
            .active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
            && let Some(op) = epoch.operators.get_mut(id)
        {
            update(op);
        }
    }

    fn phase(&self, id: &str, phase: OperatorPhase) {
        self.update(id, |op| op.phase = phase);
    }
}

pub(crate) struct ProgressGuard<'a>(&'a EpochProgress);

impl Drop for ProgressGuard<'_> {
    fn drop(&mut self) {
        *self.0.active.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

pub(crate) fn record(delta: &mut Delta, key: &Key) {
    delta
        .entry(key.stream.clone())
        .or_default()
        .insert((key.time, key.sample));
}

/// Apply source commands in request order. Recovery uses the same code to
/// reproduce the source half of each published epoch.
pub(crate) fn apply_source(
    old: &Snapshot,
    candidate: &mut Snapshot,
    delta: &mut Delta,
    sequence: u64,
    mutations: Vec<Mutation>,
) -> Result<()> {
    for mutation in mutations {
        match mutation {
            Mutation::Put { key, data } => {
                if candidate.row(&key)?.is_none_or(|row| row.data != data) {
                    // Writes that cancel within an epoch keep their last material revision.
                    let revision = old
                        .row(&key)?
                        .filter(|row| row.data == data)
                        .map_or(sequence, |row| row.revision);
                    record(delta, &key);
                    candidate.put(Reading {
                        key,
                        data,
                        revision,
                    })?;
                }
            }
            Mutation::Delete { key } => {
                if candidate.delete(&key)? {
                    record(delta, &key);
                }
            }
            Mutation::DeleteRange { stream, start, end } => {
                for key in candidate.delete_range(&stream, start, end)? {
                    record(delta, &key);
                }
            }
        }
    }
    Ok(())
}

/// The input rows one group's function receives, in evaluation order: every
/// row in the group's span, and for each as-of input valid at the group's
/// timestamp its latest rows within the role's maximum age.
pub(crate) fn group_inputs(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    group: i64,
    limit: usize,
) -> Result<Vec<InputRow>> {
    let mut remaining = limit;
    collect_group_inputs(snapshot, declared, op, group, || {
        if remaining == 0 {
            return Err(Error::Capacity(format!("operator {} input rows", op.id)));
        }
        remaining -= 1;
        Ok(())
    })
}

fn collect_group_inputs(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    group: i64,
    mut reserve_row: impl FnMut() -> Result<()>,
) -> Result<Vec<InputRow>> {
    let (start, end) = op.window.span(group);
    let mut relation = BTreeMap::new();
    let mut add = |m: &Input, rows: &mut dyn Iterator<Item = Result<Reading>>| -> Result<()> {
        for row in rows {
            let row = row?;
            let key = (m.role.clone(), row.key.clone());
            let value = InputRow {
                role: m.role.clone(),
                reading: row,
                context: m.context.clone(),
            };
            match relation.entry(key) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    reserve_row()?;
                    entry.insert(value);
                }
                std::collections::btree_map::Entry::Occupied(mut entry) => {
                    entry.insert(value);
                }
            }
        }
        Ok(())
    };
    let mut driven = false;
    for m in declared
        .iter()
        .filter(|m| driving(op, m) && m.overlaps(start, end))
    {
        let upper = match (end.checked_add(1), m.valid_to) {
            (Some(end), Some(to)) => Some(end.min(to)),
            (end, to) => end.or(to),
        };
        let mut rows = snapshot
            .range(&m.stream, Some(start.max(m.valid_from)), upper)
            .inspect(|_| driven = true);
        add(m, &mut rows)?;
    }
    // As-of roles create no groups: a group without other rows reads none.
    if !driven {
        return Ok(Vec::new());
    }
    for m in declared.iter().filter(|m| m.contains(group)) {
        let Some(as_of) = op.as_of.get(&m.role) else {
            continue;
        };
        let earliest = group.saturating_sub(as_of.max_age_ns).max(m.valid_from);
        let latest = snapshot
            .slots(&m.stream, Some(earliest), group.checked_add(1))
            .next_back()
            .transpose()?
            .map(|(time, _)| time);
        if let Some(time) = latest {
            add(
                m,
                &mut snapshot.range(&m.stream, Some(time), time.checked_add(1)),
            )?;
        }
    }
    Ok(relation.into_values().collect())
}

/// Whether an input's rows create groups: every input but an as-of one.
fn driving(op: &Operator, m: &Input) -> bool {
    !op.as_of.contains_key(&m.role)
}

/// Inputs valid in a group, including streams with no readings in it: those
/// overlapping its span, and as-of ones valid at its timestamp.
pub(crate) fn inputs_in_group(op: &Operator, declared: &[Input], group: i64) -> Vec<Input> {
    let (start, end) = op.window.span(group);
    declared
        .iter()
        .filter(|m| {
            if driving(op, m) {
                m.overlaps(start, end)
            } else {
                m.contains(group)
            }
        })
        .cloned()
        .collect()
}

/// The group timestamps an as-of input's row at `time` may be read at:
/// from `time` until the stream's next row in `snapshot`, within the role's
/// maximum age and the input's validity. None if it is read at none.
fn served(snapshot: &Snapshot, m: &Input, as_of: AsOf, time: i64) -> Result<Option<(i64, i64)>> {
    if time < m.valid_from {
        return Ok(None);
    }
    let mut last = time.saturating_add(as_of.max_age_ns);
    if let Some((next, _)) = snapshot
        .slots(&m.stream, time.checked_add(1), None)
        .next()
        .transpose()?
    {
        last = last.min(next - 1);
    }
    if let Some(to) = m.valid_to {
        last = last.min(to - 1);
    }
    Ok((time <= last).then_some((time, last)))
}

/// Groups with a timestamp in `[first, last]` and a row of a driving input
/// in `snapshot`: the groups an as-of row read over that range reaches.
fn groups_between(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    (first, last): (i64, i64),
    groups: &mut BTreeSet<i64>,
    limit: usize,
) -> Result<()> {
    // Rows of a group at `first` start no earlier than this, and rows of one
    // at `last` end no later than that.
    let (from, to) = match op.window {
        Window::Pointwise => (first, last),
        Window::Fixed { width_ns, .. } => (first, last.saturating_add(width_ns - 1)),
        Window::Rolling {
            lookback_ns,
            lookahead_ns,
            ..
        } => (
            first.saturating_sub(lookback_ns),
            last.saturating_add(lookahead_ns),
        ),
    };
    for m in declared.iter().filter(|m| driving(op, m)) {
        for slot in snapshot.slots(&m.stream, Some(from), to.checked_add(1)) {
            let (time, _) = slot?;
            if !m.contains(time) {
                continue;
            }
            for group in op.window.groups(time)? {
                if (first..=last).contains(&group) {
                    groups.insert(group);
                }
            }
            if groups.len() > limit {
                return Err(Error::Capacity(format!("operator {} groups", op.id)));
            }
        }
    }
    Ok(())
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
    let kept =
        |a: Option<&&Operator>, b: &Operator| a.is_some_and(|a| crate::plan::same_definition(a, b));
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
    // The previous cached publication continues serving on retained ports
    // while a replacement generation evaluates.
    for op in new.operators.iter().filter(|op| op.cached.is_some()) {
        if let Some(prior) = old
            .into_iter()
            .flat_map(|plan| &plan.operators)
            .find(|prior| prior.id == op.id && prior.cached.is_some())
        {
            for stream in op
                .outputs
                .values()
                .filter(|stream| prior.outputs.values().any(|old| old == *stream))
            {
                cleared.remove(stream);
            }
        }
    }
    cleared
}

pub(crate) struct ActivationStaging<'a> {
    storage: &'a Staging,
    operators: BTreeSet<usize>,
}

pub(crate) fn prepare_activation<'a>(
    old: &Snapshot,
    candidate: &mut Snapshot,
    delta: &mut Delta,
    storage: Option<&'a Staging>,
) -> Result<Option<ActivationStaging<'a>>> {
    let plan = candidate.plan.as_deref().expect("activated plan");
    let compiled = candidate.compiled.as_ref().expect("compiled activation");
    let staging = storage.and_then(|storage| {
        let operators: BTreeSet<_> = plan
            .operators
            .iter()
            .enumerate()
            .filter_map(|(index, op)| rebuild::eligible(old, op).then_some(index))
            .collect();
        (!operators.is_empty()).then_some(ActivationStaging { storage, operators })
    });
    for stream in cleared_streams(old.plan.as_deref(), plan) {
        let staged = staging.as_ref().is_some_and(|staging| {
            compiled
                .owners
                .get(&stream)
                .is_some_and(|index| staging.operators.contains(index))
        });
        // A staged writer merges the old histories itself. It records
        // retractions in its files and can leave unchanged days alone.
        if !staged && let Some(rows) = candidate.streams.remove(&stream) {
            delta.insert(stream, rows.keys().collect::<Result<_>>()?);
        }
    }
    if let Some(staging) = &staging {
        staging.storage.prepare()?;
    }
    Ok(staging)
}

#[derive(Default)]
struct TaskInputs {
    rows: Delta,
    blocks: BTreeMap<String, Vec<SealedBlock>>,
}

impl TaskInputs {
    fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.blocks.is_empty()
    }

    fn slots(&self, stream: &str, epoch: u64) -> impl Iterator<Item = Result<(i64, i64)>> + '_ {
        self.rows
            .get(stream)
            .into_iter()
            .flatten()
            .copied()
            .map(Ok)
            .chain(
                self.blocks
                    .get(stream)
                    .into_iter()
                    .flatten()
                    .flat_map(move |block| block.changed_slots(epoch)),
            )
    }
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
/// A changed row of an as-of input affects every group with other rows whose
/// timestamp reads it now or read it before: from its time until the
/// stream's next row, within the maximum age.
///
/// Fails past `limit` groups, checked while the set is built because one
/// rolling reading can affect many.
fn affected_groups(
    old: &Snapshot,
    candidate: &Snapshot,
    op: &Operator,
    previous: &[Input],
    current: &[Input],
    inputs: &TaskInputs,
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
        members
            .0
            .iter()
            .chain(&members.1)
            .any(|m| driving(op, m) && m.contains(time))
    };
    // An as-of row reaches the groups that read it in either snapshot, in
    // each snapshot's groups.
    let as_of = |members: &(Vec<&Input>, Vec<&Input>), time, groups: &mut BTreeSet<i64>| {
        for (snapshot, declared) in [(old, previous), (candidate, current)] {
            for m in members.0.iter().chain(&members.1) {
                let Some(&as_of) = op.as_of.get(&m.role) else {
                    continue;
                };
                if let Some(range) = served(snapshot, m, as_of, time)? {
                    groups_between(snapshot, declared, op, range, groups, limit)?;
                }
            }
        }
        Ok::<_, Error>(())
    };
    let mut groups = BTreeSet::new();
    for (stream, members) in &by_stream {
        for slot in inputs.slots(stream, candidate.epoch) {
            let (time, _) = slot?;
            if valid(members, time) {
                groups.extend(op.window.groups(time)?);
                if groups.len() > limit {
                    return Err(full());
                }
            }
            as_of(members, time, &mut groups)?;
        }
    }
    if previous == current {
        return Ok(groups);
    }
    let mut observed = BTreeSet::new();
    for (stream, members) in &by_stream {
        let rebound = members.0 != members.1;
        for slot in old
            .slots(stream, None, None)
            .chain(candidate.slots(stream, None, None))
        {
            let (time, _) = slot?;
            if rebound {
                as_of(members, time, &mut groups)?;
            }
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
        for slot in old.slots(stream, None, None) {
            observed.extend(op.window.anchor(slot?.0)?);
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
pub(crate) fn preview(
    old: &Snapshot,
    plan: Plan,
    limits: &Limits,
    can_stage: bool,
) -> Result<PlanPreview> {
    let mut candidate = old.clone();
    candidate.set_plan(Arc::new(plan))?;
    let plan = candidate.plan.clone().expect("plan");
    let compiled = candidate.compiled.clone().expect("compiled plan");
    let mut delta = Delta::new();
    let mut cleared = BTreeMap::new();
    for stream in cleared_streams(old.plan.as_deref(), &plan) {
        if let Some(rows) = candidate.streams.remove(&stream) {
            let keys = rows.keys().collect::<Result<BTreeSet<_>>>()?;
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
        let streams = TaskInputs {
            rows: read
                .chain(op.outputs.values().map(String::as_str))
                .filter_map(|s| Some((s.to_owned(), delta.get(s)?.clone())))
                .collect(),
            ..TaskInputs::default()
        };
        let mut groups = if op.cached.is_some() {
            BTreeSet::new()
        } else {
            affected_groups(old, &candidate, op, inputs, current, &streams, usize::MAX)?
        };
        if let Some(&first) = groups.first()
            && op.function.is_sequential()
        {
            groups.extend(sequence_groups(&candidate, current, op, first)?);
        }
        // Read from the published rows: an operator downstream of a cleared
        // one reads its results again once they are recomputed.
        let mut input_rows = 0;
        let mut largest_group = 0;
        for &group in &groups {
            let rows = group_inputs(old, current, op, group, usize::MAX)?.len();
            input_rows += rows;
            largest_group = largest_group.max(rows);
        }
        within_limits &= if can_stage && rebuild::eligible(old, op) {
            (groups.is_empty() || limits.max_groups_per_operator > 0)
                && largest_group <= limits.max_input_rows
        } else {
            groups.len() <= limits.max_groups_per_operator && input_rows <= limits.max_input_rows
        };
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
        release(&compiled.children[index], &mut pending, &mut ready);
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
    timings: Option<OperatorTimings>,
    staged: Vec<StagedBlock>,
}

/// The inputs `op` read under the previous plan if its definition is
/// unchanged, so that it diffs them; a new or redefined operator starts from
/// none, which rebuilds it.
fn previous_inputs<'a>(old: &'a Snapshot, op: &Operator) -> &'a [Input] {
    old.plan
        .as_ref()
        .zip(old.compiled.as_ref())
        .and_then(|(plan, compiled)| {
            let old_index = *compiled.index.get(&op.id)?;
            crate::plan::same_definition(&plan.operators[old_index], op)
                .then(|| compiled.inputs[old_index].as_slice())
        })
        .unwrap_or_default()
}

#[derive(Clone, Copy)]
pub(crate) struct EvaluationContext<'a> {
    pub executor: &'a dyn Executor,
    pub limits: &'a Limits,
    pub progress: &'a EpochProgress,
}

fn evaluate_node(
    old: &Snapshot,
    candidate: &Snapshot,
    index: usize,
    inputs: &TaskInputs,
    context: EvaluationContext<'_>,
    rebuild: bool,
) -> Result<TaskResult> {
    let EvaluationContext {
        executor,
        limits,
        progress,
    } = context;
    let started = Instant::now();
    let plan = candidate.plan.as_ref().expect("active plan");
    let compiled = candidate.compiled.as_ref().expect("compiled plan");
    let op = &plan.operators[index];
    let current = &compiled.inputs[index];
    let previous = if rebuild {
        &[]
    } else {
        previous_inputs(old, op)
    };
    let mut groups = affected_groups(
        old,
        candidate,
        op,
        previous,
        current,
        inputs,
        limits.max_groups_per_operator,
    )?;
    // A blocked branch may have missed deletions across several epochs. Its
    // existing output groups must be revisited even if no inputs remain there.
    if rebuild {
        for stream in op.outputs.values() {
            for slot in old.slots(stream, None, None) {
                groups.extend(op.window.anchor(slot?.0)?);
                if groups.len() > limits.max_groups_per_operator {
                    return Err(Error::Capacity(format!("operator {} groups", op.id)));
                }
            }
        }
    }
    let timings = (limits.profile_operator.as_deref() == Some(op.id.as_str())
        && !op.function.is_sequential())
    .then(|| OperatorTimings {
        window_discovery_ms: started.elapsed().as_secs_f64() * 1000.0,
        ..OperatorTimings::default()
    });
    progress.update(&op.id, |status| status.groups_found = groups.len());
    let mut staged = Snapshot {
        epoch: candidate.epoch,
        ..Snapshot::default()
    };
    for stream in op.outputs.values() {
        staged.streams.insert(
            stream.clone(),
            if rebuild {
                Default::default()
            } else {
                candidate.streams.get(stream).cloned().unwrap_or_default()
            },
        );
    }
    // Outputs an activation cleared count as changed, alongside new writes.
    let mut changed: Delta = op
        .outputs
        .values()
        .filter_map(|stream| Some((stream.clone(), inputs.rows.get(stream)?.clone())))
        .collect();
    if rebuild {
        for stream in op.outputs.values() {
            changed
                .entry(stream.clone())
                .or_default()
                .extend(old.slots(stream, None, None).collect::<Result<Vec<_>>>()?);
        }
    }
    let mut work = Work {
        old,
        candidate,
        op,
        limits,
        staged,
        changed,
        input_rows: 0,
        output_rows: 0,
        progress,
        timings,
    };
    let evaluated = if op.function.is_sequential() {
        work.sequence(&plan.id, current, groups, executor)?
    } else {
        work.independent(&plan.id, current, groups, executor)?
    };
    let Work {
        staged,
        changed,
        input_rows,
        mut timings,
        ..
    } = work;
    let diff = timings.as_ref().map(|_| Instant::now());
    let changed_rows = changes(old, &staged, &changed)?.len();
    if let (Some(timings), Some(diff)) = (&mut timings, diff) {
        timings.output_application_ms += diff.elapsed().as_secs_f64() * 1000.0;
    }
    Ok(TaskResult {
        elapsed_ms: started.elapsed().as_secs_f64() * 1000.0,
        input_rows,
        timings,
        streams: staged,
        changed,
        staged: Vec::new(),
        execution: Execution {
            operator: op.id.clone(),
            version: op.version.clone(),
            groups: evaluated,
            changed_rows,
        },
    })
}

/// One operator's evaluation in an epoch: its staged outputs, the keys it
/// changed, and the rows counted against the limits.
struct Work<'a> {
    old: &'a Snapshot,
    candidate: &'a Snapshot,
    op: &'a Operator,
    limits: &'a Limits,
    staged: Snapshot,
    changed: Delta,
    input_rows: usize,
    output_rows: usize,
    progress: &'a EpochProgress,
    timings: Option<OperatorTimings>,
}

impl Work<'_> {
    fn independent(
        &mut self,
        plan_id: &str,
        declared: &[Input],
        groups: BTreeSet<i64>,
        executor: &dyn Executor,
    ) -> Result<usize> {
        let (op, candidate, limits) = (self.op, self.candidate, self.limits);
        let total = groups.len();
        let mut groups = groups.into_iter();
        let mut inputs = Vec::new();
        let mut batch_rows = 0;
        let mut evaluated = 0;
        let remaining = AtomicUsize::new(limits.max_input_rows);
        let reserve_row = || {
            // `try_update` is newer than the workspace's minimum Rust version.
            #[allow(deprecated)]
            remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |rows| {
                    rows.checked_sub(1)
                })
                .map(|_| ())
                .map_err(|_| Error::Capacity(format!("operator {} input rows", op.id)))
        };

        loop {
            let next: Vec<_> = groups.by_ref().take(limits.workers).collect();
            if next.is_empty() {
                break;
            }
            let preparation = self.timings.as_ref().map(|_| Instant::now());
            let prepared: Vec<Result<_>> = next
                .into_par_iter()
                .map(|group| {
                    Ok(GroupInput {
                        epoch: candidate.epoch,
                        applied_through: candidate.applied,
                        plan_id: plan_id.to_owned(),
                        group,
                        rows: collect_group_inputs(candidate, declared, op, group, reserve_row)?,
                        inputs: inputs_in_group(op, declared, group),
                        previous: None,
                    })
                })
                .collect();
            if let (Some(timings), Some(preparation)) = (&mut self.timings, preparation) {
                timings.input_preparation_ms += preparation.elapsed().as_secs_f64() * 1000.0;
            }
            for input in prepared {
                let input = input?;
                if !inputs.is_empty()
                    && (inputs.len() >= MAX_RUN || batch_rows + input.rows.len() > RUN_ROWS)
                {
                    evaluated += self.write_batch(&inputs, executor)?;
                    inputs.clear();
                    batch_rows = 0;
                }
                batch_rows += input.rows.len();
                inputs.push(input);
            }
        }
        if !inputs.is_empty() || total == 0 {
            evaluated += self.write_batch(&inputs, executor)?;
        }
        self.input_rows = limits.max_input_rows - remaining.into_inner();
        Ok(evaluated)
    }

    fn write_batch(&mut self, inputs: &[GroupInput], executor: &dyn Executor) -> Result<usize> {
        let execution = self.timings.as_ref().map(|_| Instant::now());
        let outputs = executor.evaluate_groups(self.op, inputs)?;
        if let (Some(timings), Some(execution)) = (&mut self.timings, execution) {
            timings.executor_ms += execution.elapsed().as_secs_f64() * 1000.0;
        }
        if outputs.len() != inputs.len() {
            return Err(invalid(format!(
                "{} returned the wrong number of groups",
                self.op.id
            )));
        }
        let application = self.timings.as_ref().map(|_| Instant::now());
        for (input, output) in inputs.iter().zip(outputs) {
            self.write(input.group, output)?;
        }
        if let (Some(timings), Some(application)) = (&mut self.timings, application) {
            timings.output_application_ms += application.elapsed().as_secs_f64() * 1000.0;
        }
        self.progress.update(&self.op.id, |status| {
            status.groups_evaluated += inputs.len();
            status.last_group = inputs.last().map(|input| input.group);
        });
        Ok(inputs.len())
    }

    fn read(&mut self, rows: usize) -> Result<()> {
        self.input_rows += rows;
        if self.input_rows > self.limits.max_input_rows {
            return Err(Error::Capacity(format!(
                "operator {} input rows",
                self.op.id
            )));
        }
        Ok(())
    }

    /// Replaces `group`'s rows on each output stream with `output`, and
    /// returns whether any changed.
    fn write(&mut self, group: i64, output: Output) -> Result<bool> {
        let op = self.op;
        if output.keys().ne(op.outputs.keys()) {
            return Err(invalid(format!("{} returned wrong ports", op.id)));
        }
        let mut wrote = false;
        for (port, rows) in output {
            self.output_rows += rows.len();
            if self.output_rows > self.limits.max_output_rows {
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
                let key = Key::at(stream, (row.time, row.sample));
                if replacement.insert(key, row.data).is_some() {
                    return Err(invalid("duplicate output key"));
                }
            }
            let previous = self
                .staged
                .rows(stream, Some(group), group.checked_add(1))
                .map(|row| row.map(|(slot, row)| (Key::at(stream, slot), row.data)))
                .collect::<Result<Vec<_>>>()?;
            for (key, data) in previous {
                if replacement.get(&key) != Some(&data) {
                    self.staged.delete(&key)?;
                    record(&mut self.changed, &key);
                    wrote = true;
                }
            }
            for (key, data) in replacement {
                if self.staged.row(&key)?.is_none_or(|row| row.data != data) {
                    // A rebuilt but unchanged row keeps its material revision,
                    // matching the durable relation and avoiding fictitious lineage.
                    let revision = self
                        .old
                        .row(&key)?
                        .filter(|row| row.data == data)
                        .map_or(self.candidate.epoch, |row| row.revision);
                    record(&mut self.changed, &key);
                    self.staged.put(Reading {
                        key,
                        data,
                        revision,
                    })?;
                    wrote = true;
                }
            }
        }
        Ok(wrote)
    }

    /// The rows staged on each output port at `group`.
    fn stored(&self, group: i64) -> Result<Output> {
        outputs_at(self.op, &self.staged, group)
    }

    /// Evaluates a sequential operator in event-time order, from the
    /// earliest affected group. Each group receives the latest earlier group
    /// with outputs as its state. Evaluation goes on past the affected groups
    /// while the state handed forward differs from the stored one, so a
    /// repair stops where results stop changing.
    ///
    /// Groups go to the executor in runs: the groups evaluation reaches if
    /// results keep changing. An executor that batches evaluates a run in
    /// one call, and runs double while it uses them whole, so a repair that
    /// stops early sends few groups and a rebuild sends many. Returns the
    /// number of groups evaluated.
    fn sequence(
        &mut self,
        plan_id: &str,
        declared: &[Input],
        mut affected: BTreeSet<i64>,
        executor: &dyn Executor,
    ) -> Result<usize> {
        let (op, candidate, limits) = (self.op, self.candidate, self.limits);
        let batches = executor.batches_sequences();
        let mut size = if batches { FIRST_RUN } else { 1 };
        let mut evaluated = 0;
        // Whether the state handed to the next group differs from the stored one.
        let mut dirty = false;
        let mut next = affected.first().copied();
        while let Some(start) = next {
            let mut inputs = Vec::new();
            let mut rows = 0;
            let mut group = Some(start);
            while let Some(at) = group {
                let input = GroupInput {
                    epoch: candidate.epoch,
                    applied_through: candidate.applied,
                    plan_id: plan_id.to_owned(),
                    group: at,
                    rows: group_inputs(candidate, declared, op, at, limits.max_input_rows)?,
                    inputs: inputs_in_group(op, declared, at),
                    previous: None,
                };
                rows += input.rows.len();
                inputs.push(input);
                if inputs.len() >= size || rows >= RUN_ROWS {
                    break;
                }
                let following = next_group(candidate, declared, op, at)?;
                let affected = affected.range(at.saturating_add(1)..).next().copied();
                group = earliest(following, affected);
            }
            let previous = previous_group(&self.staged, candidate, declared, op, start, limits)?;
            self.read(previous.as_ref().map_or(0, |p| p.rows.len()))?;
            inputs[0].previous = previous;
            let stored = inputs
                .iter()
                .map(|input| self.stored(input.group))
                .collect::<Result<Vec<Output>>>()?;
            let direct: Vec<bool> = inputs.iter().map(|i| affected.contains(&i.group)).collect();
            let run = SequenceRun {
                inputs: &inputs,
                stored: &stored,
                direct: &direct,
                dirty,
            };
            let outputs = executor.evaluate_run(op, &run)?;
            if outputs.is_empty() || outputs.len() > inputs.len() {
                return Err(invalid(format!(
                    "{} returned the wrong number of groups",
                    op.id
                )));
            }
            let used = outputs.len();
            // Every returned output is written: each was computed from the
            // outputs before it, so even one past where results stopped
            // changing is the group's result.
            let mut last = start;
            for (input, output) in inputs.iter().zip(outputs) {
                evaluated += 1;
                if evaluated > limits.max_groups_per_operator {
                    return Err(Error::Capacity(format!("operator {} groups", op.id)));
                }
                self.read(input.rows.len())?;
                let direct = affected.remove(&input.group);
                let wrote = self.write(input.group, output)?;
                // The next group's state is this group if it has outputs, and
                // otherwise the state this group received.
                let carries = self
                    .stored(input.group)?
                    .values()
                    .any(|rows| !rows.is_empty());
                dirty = SequenceRun::dirty_after(dirty, direct, carries, wrote);
                last = input.group;
            }
            self.progress.update(&op.id, |status| {
                status.groups_found = evaluated + affected.len();
                status.groups_evaluated = evaluated;
                status.last_group = Some(last);
            });
            let following = if dirty {
                next_group(candidate, declared, op, last)?
            } else {
                None
            };
            next = earliest(following, affected.first().copied());
            if batches && used == inputs.len() {
                size = (size * 2).min(MAX_RUN);
            }
        }
        Ok(evaluated)
    }
}

/// The first groups a batching executor receives, and the most.
const FIRST_RUN: usize = 16;
const MAX_RUN: usize = 4096;
/// Input rows a run stops growing at.
const RUN_ROWS: usize = 100_000;

fn earliest(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The first group after `group` with a row of a driving input, if any.
fn next_group(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    group: i64,
) -> Result<Option<i64>> {
    let Some(after) = op.window.span(group).1.checked_add(1) else {
        return Ok(None);
    };
    let mut first: Option<i64> = None;
    for m in declared.iter().filter(|m| driving(op, m)) {
        let start = after.max(m.valid_from);
        if m.valid_to.is_some_and(|to| start >= to) {
            continue;
        }
        if let Some((time, _)) = snapshot
            .slots(&m.stream, Some(start), m.valid_to)
            .next()
            .transpose()?
        {
            first = Some(first.map_or(time, |t| t.min(time)));
        }
    }
    first
        .map(|time| Ok(op.window.groups(time)?.next()))
        .transpose()
        .map(Option::flatten)
}

/// A sequential operator's state for `group`: the latest earlier group with
/// an output row in `outputs`, with the rows it reads in `inputs`.
fn previous_group(
    outputs: &Snapshot,
    inputs: &Snapshot,
    declared: &[Input],
    op: &Operator,
    group: i64,
    limits: &Limits,
) -> Result<Option<Previous>> {
    match previous_anchor(outputs, op, group)? {
        Some(previous) => previous_at(
            outputs,
            inputs,
            declared,
            op,
            previous,
            limits.max_input_rows,
        )
        .map(Some),
        None => Ok(None),
    }
}

/// The latest group before `group` with an output row in `outputs`.
pub(crate) fn previous_anchor(
    outputs: &Snapshot,
    op: &Operator,
    group: i64,
) -> Result<Option<i64>> {
    let mut latest = None;
    for stream in op.outputs.values() {
        if let Some((time, _)) = outputs
            .slots(stream, None, Some(group))
            .next_back()
            .transpose()?
        {
            latest = latest.max(Some(time));
        }
    }
    Ok(latest
        .map(|time| op.window.anchor(time))
        .transpose()?
        .flatten())
}

/// The state group `previous` hands on: the rows it reads in `inputs` and
/// its rows in `outputs`.
pub(crate) fn previous_at(
    outputs: &Snapshot,
    inputs: &Snapshot,
    declared: &[Input],
    op: &Operator,
    previous: i64,
    limit: usize,
) -> Result<Previous> {
    let rows = group_inputs(inputs, declared, op, previous, limit)?;
    Ok(Previous {
        group: previous,
        rows,
        outputs: outputs_at(op, outputs, previous)?,
    })
}

/// The rows of `snapshot` on each of `op`'s output ports at `group`.
fn outputs_at(op: &Operator, snapshot: &Snapshot, group: i64) -> Result<Output> {
    op.outputs
        .iter()
        .map(|(port, stream)| {
            let rows = snapshot
                .rows(stream, Some(group), group.checked_add(1))
                .map(|row| {
                    row.map(|((time, sample), row)| OutputRow {
                        time,
                        sample,
                        data: row.data,
                    })
                })
                .collect::<Result<_>>()?;
            Ok((port.clone(), rows))
        })
        .collect()
}

/// Every group from `first` on: the most a sequential operator's repair can
/// evaluate, since it may run to the end of its history.
fn sequence_groups(
    snapshot: &Snapshot,
    declared: &[Input],
    op: &Operator,
    first: i64,
) -> Result<BTreeSet<i64>> {
    let mut groups = BTreeSet::from([first]);
    let mut group = first;
    while let Some(next) = next_group(snapshot, declared, op, group)? {
        groups.insert(next);
        group = next;
    }
    Ok(groups)
}

pub(crate) struct Evaluation {
    pub snapshot: Snapshot,
    /// Every key changed in the epoch, sources and outputs alike.
    pub delta: Delta,
    pub executions: Vec<Execution>,
    pub peak_workers: usize,
    pub operator_ms: BTreeMap<String, f64>,
    pub operator_timings: BTreeMap<String, OperatorTimings>,
    pub operator_input_rows: BTreeMap<String, usize>,
    pub staged: Vec<crate::store::stage::StagedBlock>,
}

/// Completion, including zero delta, releases every dependent node.
fn release(children: &[usize], pending: &mut [usize], ready: &mut VecDeque<usize>) {
    for &child in children {
        pending[child] -= 1;
        if pending[child] == 0 {
            ready.push_back(child);
        }
    }
}

/// Evaluates the active plan's operators in dependency order, in parallel.
/// `delta` holds the keys the epoch's requests and activation changed; each
/// operator sees the changes of its inputs, including same-epoch upstream ones.
pub(crate) fn evaluate(
    old: &Snapshot,
    mut candidate: Snapshot,
    mut delta: Delta,
    context: EvaluationContext<'_>,
    pool: &rayon::ThreadPool,
    retry: bool,
    activation: Option<ActivationStaging<'_>>,
) -> Result<Evaluation> {
    let EvaluationContext {
        limits, progress, ..
    } = context;
    let (Some(plan), Some(compiled)) = (candidate.plan.clone(), candidate.compiled.clone()) else {
        return Ok(Evaluation {
            snapshot: candidate,
            delta,
            executions: Vec::new(),
            peak_workers: 0,
            operator_ms: BTreeMap::new(),
            operator_timings: BTreeMap::new(),
            operator_input_rows: BTreeMap::new(),
            staged: Vec::new(),
        });
    };
    progress.plan(&plan);
    candidate
        .failures
        .retain(|id, _| compiled.index.contains_key(id));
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
    let mut operator_timings = BTreeMap::new();
    let mut operator_input_rows = BTreeMap::new();
    let mut staged = Vec::new();
    let mut staged_outputs = BTreeMap::<String, Vec<SealedBlock>>::new();
    // Keep the coordinator on the calling thread while it waits for results.
    // A one-worker pool must still be able to execute the first ready task.
    pool.in_place_scope(|scope| -> Result<()> {
        let mut running = 0;
        let mut completed = 0;
        let mut failure = None;
        while completed < plan.operators.len() {
            while failure.is_none() && running < limits.workers && !ready.is_empty() {
                let index = ready.pop_front().expect("ready task");
                let op = &plan.operators[index];
                if op.cached.is_some() {
                    candidate.failures.remove(&op.id);
                    progress.phase(&op.id, OperatorPhase::Done);
                    completed += 1;
                    release(&compiled.children[index], &mut pending, &mut ready);
                    continue;
                }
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
                let storage = activation
                    .as_ref()
                    .filter(|activation| activation.operators.contains(&index))
                    .map(|activation| activation.storage);
                let mut inputs = TaskInputs::default();
                if storage.is_none() {
                    for stream in streams {
                        if let Some(keys) = delta.get(stream) {
                            inputs.rows.insert(stream.clone(), keys.clone());
                        }
                        if let Some(blocks) = staged_outputs.get(stream) {
                            inputs.blocks.insert(stream.clone(), blocks.clone());
                        }
                    }
                }
                let blocked_by: BTreeSet<String> = compiled.inputs[index]
                    .iter()
                    .filter_map(|input| compiled.owners.get(&input.stream))
                    .filter_map(|&parent| candidate.failures.get(&plan.operators[parent].id))
                    .flat_map(|failure| failure.blocked_by.iter().cloned())
                    .collect();
                let stale = old.failures.get(&op.id);
                let unchanged = previous_inputs(old, op) == compiled.inputs[index]
                    && old
                        .plan
                        .as_ref()
                        .and_then(|p| p.operators.iter().find(|o| o.id == op.id))
                        .is_some_and(|previous| crate::plan::same_definition(previous, op));
                let dormant = stale.is_some_and(|f| f.error.is_some())
                    && !retry
                    && inputs.is_empty()
                    && unchanged;
                if limits.isolate_failures && (!blocked_by.is_empty() || dormant) {
                    progress.phase(
                        &op.id,
                        if dormant && blocked_by.is_empty() {
                            OperatorPhase::Failed
                        } else {
                            OperatorPhase::Blocked
                        },
                    );
                    let failure = if dormant && blocked_by.is_empty() {
                        stale.expect("failed operator").clone()
                    } else {
                        OperatorFailure {
                            error: None,
                            blocked_by,
                            since_epoch: stale.map_or(candidate.epoch, |f| f.since_epoch),
                        }
                    };
                    retain_failed(old, &mut candidate, op, failure);
                    completed += 1;
                    release(&compiled.children[index], &mut pending, &mut ready);
                    continue;
                }
                let rebuild = stale.is_some();
                // With no changed input and the same inputs as before, the
                // operator has no groups to evaluate; skip its task.
                if storage.is_none()
                    && !rebuild
                    && inputs.is_empty()
                    && previous_inputs(old, op) == compiled.inputs[index]
                {
                    progress.phase(&op.id, OperatorPhase::Done);
                    completed += 1;
                    operator_ms.insert(op.id.clone(), 0.0);
                    operator_input_rows.insert(op.id.clone(), 0);
                    executions.push(Execution {
                        operator: op.id.clone(),
                        version: op.version.clone(),
                        groups: 0,
                        changed_rows: 0,
                    });
                    release(&compiled.children[index], &mut pending, &mut ready);
                    continue;
                }
                let frozen = candidate.clone();
                let sender = sender.clone();
                progress.phase(&op.id, OperatorPhase::Running);
                scope.spawn(move |_| {
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        if let Some(storage) = storage {
                            rebuild::task(old, &frozen, index, context, storage)
                        } else {
                            evaluate_node(old, &frozen, index, &inputs, context, rebuild)
                        }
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
            progress.phase(
                &plan.operators[index].id,
                if result.is_ok() {
                    OperatorPhase::Done
                } else {
                    OperatorPhase::Failed
                },
            );
            match result {
                Ok(result) if failure.is_none() => {
                    candidate.failures.remove(&plan.operators[index].id);
                    operator_ms.insert(plan.operators[index].id.clone(), result.elapsed_ms);
                    if let Some(timings) = result.timings {
                        operator_timings.insert(plan.operators[index].id.clone(), timings);
                    }
                    operator_input_rows.insert(plan.operators[index].id.clone(), result.input_rows);
                    for (stream, rows) in result.streams.streams {
                        candidate.streams.insert(stream, rows);
                    }
                    for (stream, keys) in result.changed {
                        delta.entry(stream).or_default().extend(keys);
                    }
                    // Dependents read private blocks from the candidate.
                    // Their change discovery reads keys lazily from the same
                    // blocks, without adding those versions to the row log.
                    for file in result.staged {
                        file.install(&mut candidate);
                        let (stream, block) = file.output();
                        staged_outputs
                            .entry(stream.to_owned())
                            .or_default()
                            .push(block.clone());
                        staged.push(file);
                    }
                    executions.push(result.execution);
                    release(&compiled.children[index], &mut pending, &mut ready);
                }
                Ok(_) => {}
                Err(error) => {
                    if limits.isolate_failures && isolatable(&error) {
                        let op = &plan.operators[index];
                        let failure = OperatorFailure {
                            error: Some(error.to_string()),
                            blocked_by: BTreeSet::from([op.id.clone()]),
                            since_epoch: old
                                .failures
                                .get(&op.id)
                                .map_or(candidate.epoch, |f| f.since_epoch),
                        };
                        retain_failed(old, &mut candidate, op, failure);
                        release(&compiled.children[index], &mut pending, &mut ready);
                    } else if failure.is_none() {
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
    if !staged.is_empty() {
        activation.expect("staged outputs").storage.sync()?;
    }
    executions.sort_by(|a, b| a.operator.cmp(&b.operator));
    Ok(Evaluation {
        snapshot: candidate,
        delta,
        executions,
        peak_workers: peak,
        operator_ms,
        operator_timings,
        operator_input_rows,
        staged,
    })
}

fn isolatable(error: &Error) -> bool {
    matches!(
        error,
        Error::Execution(_)
            | Error::Invalid(_)
            | Error::Capacity(_)
            | Error::Io(_)
            | Error::Arrow(_)
            | Error::Json(_)
    )
}

/// Discard this attempt, including activation clears, for the retained ports.
/// No partial writes from a failed operator reach the published relation.
fn retain_failed(
    old: &Snapshot,
    candidate: &mut Snapshot,
    op: &Operator,
    failure: OperatorFailure,
) {
    for stream in op.outputs.values() {
        if let Some(rows) = old.streams.get(stream) {
            candidate.streams.insert(stream.clone(), rows.clone());
        } else {
            candidate.streams.remove(stream);
        }
    }
    candidate.failures.insert(op.id.clone(), failure);
}

/// Signed changes between `old` and `new` at the `delta` keys, in stream and
/// key order: a key's retraction precedes its insertion.
pub(crate) fn changes(old: &Snapshot, new: &Snapshot, delta: &Delta) -> Result<Vec<Change>> {
    let mut changes = Vec::new();
    for (stream, keys) in delta {
        for &(time, sample) in keys {
            let key = Key::at(stream, (time, sample));
            let before = old.row(&key)?;
            let after = new.row(&key)?;
            if before.as_ref().map(|r| &r.data) == after.as_ref().map(|r| &r.data) {
                continue;
            }
            for (weight, row) in [(-1, before), (1, after)] {
                if let Some(row) = row {
                    changes.push(Change {
                        epoch: new.epoch,
                        ordinal: changes.len() as u64,
                        weight,
                        row: row.into_reading(stream, (time, sample)),
                    });
                }
            }
        }
    }
    Ok(changes)
}
