//! What every run of one template under one plan shares.

use crate::{Object, Plan, Result, invalid};
use escapement_geometry::{Role, UNBOUNDED_END, UNBOUNDED_START};
use escapement_plan::{Binding, Canonical, Json, Reads, RoleSpec, Template};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

/// The template, and each of its instances' parameters, outputs and
/// bindings: what a worker receives once per plan and template, and caches
/// by [`digest`](Context::digest).
#[derive(Clone, Debug, PartialEq)]
pub struct Context {
    id: String,
    template: Template,
    instances: BTreeMap<String, InstanceContext>,
    json: Canonical,
    digest: String,
}

/// One instance, as a run needs it.
#[derive(Clone, Debug, PartialEq)]
pub struct InstanceContext {
    /// The JSON object the function receives.
    pub parameters: Object,
    /// Each port, to the stream it owns.
    pub outputs: BTreeMap<String, String>,
    /// The instance's bindings, in the plan's order.
    pub bindings: Vec<Binding>,
}

fn end(t: i64, unbounded: i64) -> Json {
    if t == unbounded { Json::Null } else { json!(t) }
}

impl Context {
    /// The context of `template` in `plan`, which should be valid. Refuses a
    /// template the plan lacks, and an instance that does not output every
    /// port.
    pub fn new(plan: &Plan, template: &str) -> Result<Self> {
        let t = plan
            .templates
            .get(template)
            .ok_or_else(|| invalid(format!("the plan has no template {template:?}")))?;
        let mut instances = BTreeMap::new();
        for (id, instance) in plan
            .instances
            .range(escapement_plan::InstanceId::new(template, "")..)
        {
            if id.template != template {
                break;
            }
            if instance.outputs.keys().ne(t.ports.iter()) {
                return Err(invalid(format!(
                    "instance {id} must output every port of its template"
                )));
            }
            instances.insert(
                id.key.clone(),
                InstanceContext {
                    parameters: instance.parameters.clone(),
                    outputs: instance.outputs.clone(),
                    bindings: plan.bindings_of(id).cloned().collect(),
                },
            );
        }
        let encoded = json!({
            "template": template,
            "definition": t.definition().value(),
            "instances": instances.iter().map(|(key, i)| (key.clone(), json!({
                "parameters": i.parameters,
                "outputs": i.outputs,
                "bindings": i.bindings.iter().map(|b| json!({
                    "role": b.role,
                    "stream": b.stream,
                    "valid_from": end(b.span.start, UNBOUNDED_START),
                    "valid_to": end(b.span.end, UNBOUNDED_END),
                    "context": b.context,
                })).collect::<Vec<_>>(),
            }))).collect::<serde_json::Map<_, _>>(),
        });
        let json = Canonical::new(&encoded);
        let digest = Sha256::digest(json.as_str().as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        Ok(Self {
            id: template.to_owned(),
            template: t.clone(),
            instances,
            json,
            digest,
        })
    }

    /// The template's id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// The template.
    pub fn template(&self) -> &Template {
        &self.template
    }

    /// The instance `key`.
    pub fn instance(&self, key: &str) -> Option<&InstanceContext> {
        self.instances.get(key)
    }

    /// Every instance, by key.
    pub fn instances(&self) -> &BTreeMap<String, InstanceContext> {
        &self.instances
    }

    /// The canonical JSON a worker receives: the template's id and
    /// definition, and each instance's parameters, outputs and bindings.
    pub fn json(&self) -> &str {
        self.json.as_str()
    }

    /// The lowercase hex SHA-256 of [`json`](Self::json).
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// The roles on bound streams, by name.
    pub(crate) fn bound_roles(&self) -> impl Iterator<Item = (&str, &RoleSpec)> {
        self.template
            .roles
            .iter()
            .filter(|(_, r)| r.reads == Reads::Bound)
            .map(|(n, r)| (n.as_str(), r))
    }

    /// The roles on the template's own ports, by name, with their ports.
    pub(crate) fn own_roles(&self) -> impl Iterator<Item = (&str, &RoleSpec, &BTreeSet<String>)> {
        self.template
            .roles
            .iter()
            .filter_map(|(n, r)| match &r.reads {
                Reads::OwnPorts(ports) => Some((n.as_str(), r, ports)),
                Reads::Bound => None,
            })
    }

    /// The bound role `name`, as geometry sees it.
    pub(crate) fn bound_role(&self, name: &str) -> Option<Role> {
        self.template
            .roles
            .get(name)
            .filter(|r| r.reads == Reads::Bound)
            .map(RoleSpec::role)
    }

    /// The ports some own-ports role reads.
    pub(crate) fn read_ports(&self) -> BTreeSet<String> {
        self.own_roles()
            .flat_map(|(_, _, ports)| ports.iter().cloned())
            .collect()
    }
}
