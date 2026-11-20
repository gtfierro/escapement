use crate::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug)]
pub(crate) struct CompiledPlan {
    /// Distinct producer operators each operator reads from.
    pub indegree: Vec<usize>,
    pub children: Vec<Vec<usize>>,
    /// Output stream -> owning operator index.
    pub owners: BTreeMap<String, usize>,
    /// Operator ID -> index into `Plan::operators`.
    pub index: BTreeMap<String, usize>,
    /// Each operator's inputs, sorted and deduplicated.
    pub inputs: Vec<Vec<Input>>,
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn validate_plan(plan: &Plan) -> Result<()> {
    compile(plan).map(|_| ())
}

/// An operator's definition: everything but its inputs. `(id, version)` names
/// it immutably; inputs may change between plans without a new version.
pub(crate) fn definition(op: &Operator) -> Operator {
    Operator {
        inputs: Vec::new(),
        ..op.clone()
    }
}

/// Whether two operators share a definition, whatever their inputs.
pub(crate) fn same_definition(a: &Operator, b: &Operator) -> bool {
    a.id == b.id
        && a.version == b.version
        && a.outputs == b.outputs
        && a.window == b.window
        && a.function == b.function
        && a.parameters == b.parameters
        && a.as_of == b.as_of
        && a.cached == b.cached
}

pub(crate) fn compile(plan: &Plan) -> Result<CompiledPlan> {
    if plan.id.is_empty() {
        return Err(invalid("plan ID must be nonempty"));
    }
    let mut cached = plan
        .operators
        .iter()
        .filter(|operator| operator.cached.is_some());
    if let Some(operator) = cached.next()
        && (cached.next().is_some()
            || operator.cached.is_some_and(|cached| cached.every_ms == 0)
            || operator.function.is_sequential()
            || !matches!(operator.window, Window::Pointwise | Window::Fixed { .. }))
    {
        return Err(invalid(
            "one cached independent pointwise or fixed operator with a positive interval is supported per plan",
        ));
    }
    let mut ids = BTreeSet::new();
    let mut owners = BTreeMap::new();
    for (index, op) in plan.operators.iter().enumerate() {
        if op.id.is_empty() || op.version.is_empty() || !ids.insert(&op.id) {
            return Err(invalid("operator IDs must be unique and versions nonempty"));
        }
        if op.outputs.is_empty() {
            return Err(invalid("operator requires declared output ports"));
        }
        for (port, stream) in &op.outputs {
            if port.is_empty()
                || stream.is_empty()
                || owners.insert(stream.clone(), index).is_some()
            {
                return Err(invalid("output ports need unique stream ownership"));
            }
        }
        op.window.validate()?;
        // Rolling windows overlap, so no window comes before another.
        if op.function.is_sequential() && matches!(op.window, Window::Rolling { .. }) {
            return Err(invalid(
                "a sequential function needs a pointwise or fixed window",
            ));
        }
        if op.parameters.keys().any(String::is_empty) {
            return Err(invalid("parameter names must be nonempty"));
        }
        if !op.as_of.is_empty() {
            if op
                .as_of
                .iter()
                .any(|(role, as_of)| role.is_empty() || as_of.max_age_ns <= 0)
            {
                return Err(invalid("as-of roles need a name and a positive max_age_ns"));
            }
            // Native functions read every row of a group alike.
            if !matches!(op.function, Function::Python { .. }) {
                return Err(invalid("as-of inputs need a Python function"));
            }
        }
        // A stream may appear more than once in one role, for example after
        // it moves away and back, but never with two contexts at one time.
        let mut seen = BTreeMap::<_, Vec<&Input>>::new();
        for input in &op.inputs {
            if input.stream.is_empty()
                || input.role.is_empty()
                || input.valid_to.is_some_and(|end| end <= input.valid_from)
            {
                return Err(invalid(
                    "inputs need a stream, a role and a nonempty validity",
                ));
            }
            let existing = seen.entry((&input.stream, &input.role)).or_default();
            if existing.iter().any(|other| {
                other.context != input.context
                    && input.valid_to.is_none_or(|end| other.valid_from < end)
                    && other.valid_to.is_none_or(|end| input.valid_from < end)
            }) {
                return Err(invalid("overlapping inputs with conflicting context"));
            }
            existing.push(input);
        }
        match &op.function {
            Function::Mean { port, .. }
            | Function::Sum { port }
            | Function::Max { port }
            | Function::Min { port }
            | Function::Count { port }
            | Function::Threshold { port, .. }
            | Function::CumulativeSum { port, .. }
            | Function::Integral { port, .. } => {
                if op.outputs.len() != 1 || !op.outputs.contains_key(port) {
                    return Err(invalid("native function requires its single declared port"));
                }
                if let Function::Threshold { above, .. } = op.function
                    && !above.is_finite()
                {
                    return Err(invalid("threshold must be finite"));
                }
                if let Function::CumulativeSum { reset, .. } | Function::Integral { reset, .. } =
                    op.function
                    && reset.is_some_and(|reset| reset.width_ns <= 0)
                {
                    return Err(invalid("reset width must be positive"));
                }
                if let Function::Integral {
                    per_ns, max_gap_ns, ..
                } = op.function
                {
                    if op.window != Window::Pointwise {
                        return Err(invalid("integral needs a pointwise window"));
                    }
                    if per_ns <= 0 || max_gap_ns.is_some_and(|gap| gap <= 0) {
                        return Err(invalid("integral per_ns and max_gap_ns must be positive"));
                    }
                }
            }
            Function::Python {
                path,
                sha256,
                entrypoint,
                batch,
                sequential,
            } => {
                // A sequential window needs the result before it, which a
                // batch call over every window cannot provide.
                if *batch && *sequential {
                    return Err(invalid(
                        "a Python function cannot be both batch and sequential",
                    ));
                }
                if sha256.len() != 64
                    || !sha256.bytes().all(|c| c.is_ascii_hexdigit())
                    || path.is_empty()
                    || entrypoint.is_empty()
                {
                    return Err(invalid(
                        "Python requires module path, SHA256 digest, and entrypoint",
                    ));
                }
            }
        }
    }
    let mut parents = vec![BTreeSet::new(); plan.operators.len()];
    let mut children = vec![Vec::new(); plan.operators.len()];
    let resolved: Vec<Vec<Input>> = plan
        .operators
        .iter()
        .map(|op| {
            op.inputs
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect()
        })
        .collect();
    for (index, inputs) in resolved.iter().enumerate() {
        for input in inputs {
            if let Some(&parent) = owners.get(&input.stream) {
                parents[index].insert(parent);
            }
        }
        for &parent in &parents[index] {
            children[parent].push(index);
        }
    }
    let indegree: Vec<_> = parents.iter().map(BTreeSet::len).collect();
    let mut remaining = indegree.clone();
    let mut ready: Vec<_> = remaining
        .iter()
        .enumerate()
        .filter_map(|(i, n)| (*n == 0).then_some(i))
        .collect();
    let mut visited = 0;
    while let Some(i) = ready.pop() {
        visited += 1;
        for &child in &children[i] {
            remaining[child] -= 1;
            if remaining[child] == 0 {
                ready.push(child);
            }
        }
    }
    if visited != plan.operators.len() {
        return Err(invalid("dataflow must be acyclic"));
    }
    Ok(CompiledPlan {
        indegree,
        children,
        owners,
        index: plan
            .operators
            .iter()
            .enumerate()
            .map(|(index, op)| (op.id.clone(), index))
            .collect(),
        inputs: resolved,
    })
}
