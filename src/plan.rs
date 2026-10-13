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
    /// Each operator's memberships, sorted, as `bindings` resolves them.
    pub bindings: Vec<Vec<Membership>>,
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn validate_plan(plan: &Plan) -> Result<()> {
    compile(plan).map(|_| ())
}

pub(crate) fn bindings(plan: &Plan, op: &Operator) -> Vec<Membership> {
    let mut result = BTreeSet::new();
    for input in &op.inputs {
        match input {
            Input::Streams { role, streams } => {
                for stream in streams {
                    result.insert(Membership {
                        selection: String::new(),
                        stream: stream.clone(),
                        group: op.id.clone(),
                        role: role.clone(),
                        valid_from: i64::MIN,
                        valid_to: None,
                        context: BTreeMap::new(),
                    });
                }
            }
            Input::Selection {
                selection,
                group,
                role,
            } => {
                result.extend(
                    plan.bindings
                        .memberships
                        .iter()
                        .filter(|m| {
                            &m.selection == selection && &m.group == group && &m.role == role
                        })
                        .cloned(),
                );
            }
        }
    }
    result.into_iter().collect()
}

pub(crate) fn compile(plan: &Plan) -> Result<CompiledPlan> {
    if plan.id.is_empty() {
        return Err(invalid("plan ID must be nonempty"));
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
        if let Window::Fixed { width_ns, .. } = op.window
            && width_ns <= 0
        {
            return Err(invalid("bucket width must be positive"));
        }
        let mut roles = BTreeSet::new();
        for input in &op.inputs {
            let role = match input {
                Input::Streams { role, streams } => {
                    if streams.iter().any(String::is_empty)
                        || streams.iter().collect::<BTreeSet<_>>().len() != streams.len()
                    {
                        return Err(invalid("explicit streams must be nonempty and unique"));
                    }
                    role
                }
                Input::Selection {
                    selection,
                    group,
                    role,
                } => {
                    if !plan.bindings.selections.contains_key(selection)
                        || group.is_empty()
                        || group.starts_with("_:")
                    {
                        return Err(invalid(
                            "selection must be declared and group identity stable",
                        ));
                    }
                    role
                }
            };
            if role.is_empty() || !roles.insert(role) {
                return Err(invalid("input roles must be nonempty and unique"));
            }
        }
        match &op.function {
            Function::Mean { port, .. }
            | Function::Sum { port }
            | Function::Threshold { port, .. } => {
                if op.outputs.len() != 1 || !op.outputs.contains_key(port) {
                    return Err(invalid("native function requires its single declared port"));
                }
                if let Function::Threshold { above, .. } = op.function
                    && !above.is_finite()
                {
                    return Err(invalid("threshold must be finite"));
                }
            }
            Function::Python {
                path,
                sha256,
                entrypoint,
            } => {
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
    let mut membership_ids = BTreeMap::<_, Vec<&Membership>>::new();
    for m in &plan.bindings.memberships {
        if m.stream.is_empty()
            || m.group.is_empty()
            || m.group.starts_with("_:")
            || m.role.is_empty()
            || !plan.bindings.selections.contains_key(&m.selection)
            || m.valid_to.is_some_and(|end| end <= m.valid_from)
        {
            return Err(invalid("invalid effective-time membership"));
        }
        let existing = membership_ids
            .entry((&m.selection, &m.stream, &m.group, &m.role))
            .or_default();
        if existing.iter().any(|other| {
            other.context != m.context
                && m.valid_to.is_none_or(|end| other.valid_from < end)
                && other.valid_to.is_none_or(|end| m.valid_from < end)
        }) {
            return Err(invalid("overlapping memberships with conflicting context"));
        }
        existing.push(m);
    }
    let mut parents = vec![BTreeSet::new(); plan.operators.len()];
    let mut children = vec![Vec::new(); plan.operators.len()];
    let resolved: Vec<_> = plan.operators.iter().map(|op| bindings(plan, op)).collect();
    for (index, memberships) in resolved.iter().enumerate() {
        for m in memberships {
            if let Some(&parent) = owners.get(&m.stream) {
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
        bindings: resolved,
    })
}
