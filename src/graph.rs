//! Vocabulary-independent SPARQL normalization and RDF provenance projection.
use crate::*;
use oxigraph::{
    io::RdfFormat,
    model::Term,
    sparql::{QueryResults, SparqlEvaluator},
    store::Store,
};
use std::collections::{BTreeMap, BTreeSet};

/// Query must SELECT URI-valued ?stream, ?group and literal/URI ?role.
/// Optional ?valid_from/?valid_to are integer UTC nanoseconds. Remaining bound
/// variables become explicit transform-visible context. No inference is implicit.
pub fn resolve_turtle(
    revision: &str,
    selection: &str,
    turtle: &str,
    query: &str,
    default_valid_from: i64,
) -> Result<GraphSnapshot> {
    let store = Store::new().map_err(|e| invalid(e.to_string()))?;
    store
        .load_from_reader(RdfFormat::Turtle, turtle.as_bytes())
        .map_err(|e| invalid(e.to_string()))?;
    let prepared = SparqlEvaluator::new()
        .parse_query(query)
        .map_err(|e| invalid(e.to_string()))?;
    let QueryResults::Solutions(solutions) = prepared
        .on_store(&store)
        .execute()
        .map_err(|e| invalid(e.to_string()))?
    else {
        return Err(invalid("selector must be SELECT"));
    };
    let mut memberships = BTreeSet::new();
    for solution in solutions {
        let row = solution.map_err(|e| invalid(e.to_string()))?;
        let uri = |name| -> Result<String> {
            match row.get(name) {
                Some(Term::NamedNode(n)) => Ok(n.as_str().to_owned()),
                _ => Err(invalid(format!("{name} must be a stable URI"))),
            }
        };
        let text = |name| -> Result<Option<String>> {
            match row.get(name) {
                None => Ok(None),
                Some(Term::Literal(v)) => Ok(Some(v.value().to_owned())),
                Some(Term::NamedNode(v)) => Ok(Some(v.as_str().to_owned())),
                _ => Err(invalid(format!("blank node in {name}"))),
            }
        };
        let number = |name| -> Result<Option<i64>> {
            text(name)?
                .map(|v| {
                    v.parse()
                        .map_err(|_| invalid(format!("{name} must be integer nanoseconds")))
                })
                .transpose()
        };
        let mut context = BTreeMap::new();
        for (variable, _) in row.iter() {
            let name = variable.as_str();
            if !["stream", "group", "role", "valid_from", "valid_to"].contains(&name)
                && let Some(value) = text(name)?
            {
                context.insert(name.to_owned(), value);
            }
        }
        let membership = Membership {
            selection: selection.to_owned(),
            stream: uri("stream")?,
            group: uri("group")?,
            role: text("role")?.ok_or_else(|| invalid("missing role"))?,
            valid_from: number("valid_from")?.unwrap_or(default_valid_from),
            valid_to: number("valid_to")?,
            context,
        };
        if membership
            .valid_to
            .is_some_and(|end| end <= membership.valid_from)
        {
            return Err(invalid("empty membership interval"));
        }
        memberships.insert(membership);
    }
    Ok(GraphSnapshot {
        revision: revision.to_owned(),
        selectors: BTreeMap::from([(selection.to_owned(), query.to_owned())]),
        memberships: memberships.into_iter().collect(),
    })
}

// Arbitrary IDs remain literals or map to hashed resources. Valid stream URIs
// retain their identity so the projection joins the original metadata graph.
fn literal(value: &str) -> String {
    serde_json::to_string(value).expect("string serialization")
}
fn triple(subject: &str, predicate: &str, value: &str) -> String {
    format!(
        "<{subject}> <urn:softsensor:{predicate}> {} .\n",
        literal(value)
    )
}

fn edge(subject: &str, predicate: &str, object: &str) -> String {
    format!("<{subject}> <urn:softsensor:{predicate}> <{object}> .\n")
}

fn stream_node(stream: &str) -> String {
    if oxigraph::model::NamedNode::new(stream).is_ok() {
        stream.to_owned()
    } else {
        format!(
            "urn:softsensor:stream:{}",
            crate::plan::digest(stream.as_bytes())
        )
    }
}

fn plan_node(plan: &Plan) -> Result<String> {
    Ok(format!(
        "urn:softsensor:plan:{}",
        crate::plan::digest(&serde_json::to_vec(plan)?)
    ))
}

pub(crate) fn plan_triples(plan: &Plan, epoch: u64) -> Result<String> {
    // Validate the same declaration used by scheduling, not a second graph model.
    let compiled = crate::plan::compile(plan)?;
    let root = plan_node(plan)?;
    let mut rdf = triple(&root, "planId", &plan.id);
    rdf += &triple(&root, "graphRevision", &plan.graph.revision);
    rdf += &triple(&root, "epoch", &epoch.to_string());
    // Exact canonical declaration retains selectors, context, windows and all ports.
    rdf += &triple(&root, "declaration", &serde_json::to_string(plan)?);
    for (index, (selection, query)) in plan.graph.selectors.iter().enumerate() {
        let node = format!("{root}:selector:{index}");
        rdf += &edge(&root, "selector", &node);
        rdf += &triple(&node, "selectionId", selection);
        rdf += &triple(&node, "query", query);
    }
    for (index, op) in plan.operators.iter().enumerate() {
        let node = format!("{root}:operator:{index}");
        rdf += &edge(&root, "operator", &node);
        rdf += &triple(&node, "operatorId", &op.id);
        rdf += &triple(&node, "version", &op.version);
        for parent in &compiled.parents[index] {
            rdf += &edge(&node, "dependsOn", &format!("{root}:operator:{parent}"));
        }
        for (port, stream) in &op.outputs {
            let port_node = format!("{node}:output:{}", crate::plan::digest(port.as_bytes()));
            rdf += &edge(&node, "outputPort", &port_node);
            rdf += &triple(&port_node, "portName", port);
            let stream_node = stream_node(stream);
            rdf += &edge(&port_node, "stream", &stream_node);
            rdf += &edge(&node, "writesStream", &stream_node);
            rdf += &triple(&stream_node, "streamId", stream);
        }
        for (binding_index, membership) in crate::plan::bindings(plan, op).iter().enumerate() {
            let stream = stream_node(&membership.stream);
            rdf += &edge(&node, "readsStream", &stream);
            rdf += &triple(&stream, "streamId", &membership.stream);
            let binding = format!("{node}:binding:{binding_index}");
            rdf += &edge(&node, "inputBinding", &binding);
            rdf += &edge(&binding, "stream", &stream);
            rdf += &triple(&binding, "declaration", &serde_json::to_string(membership)?);
        }
    }
    Ok(rdf)
}

pub(crate) fn lineage_triples(lineage: &Lineage, plan: &Plan) -> Result<String> {
    let root = plan_node(plan)?;
    let node = format!(
        "{root}:execution:{}:{}",
        lineage.epoch,
        crate::plan::digest(lineage.operator.as_bytes())
    );
    let index = plan
        .operators
        .iter()
        .position(|op| op.id == lineage.operator)
        .ok_or_else(|| invalid("unknown lineage operator"))?;
    let mut rdf = triple(&node, "lineage", &serde_json::to_string(lineage)?);
    rdf += &edge(&node, "operator", &format!("{root}:operator:{index}"));
    rdf += &triple(&node, "epoch", &lineage.epoch.to_string());
    rdf += &triple(
        &node,
        "appliedThrough",
        &lineage.applied_through.to_string(),
    );
    let streams: BTreeSet<_> = lineage
        .input_revisions
        .iter()
        .map(|(key, _)| &key.stream)
        .collect();
    for stream in streams {
        rdf += &edge(&node, "usedStream", &stream_node(stream));
    }
    Ok(rdf)
}
