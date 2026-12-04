//! What every run of one template under one plan shares.

use crate::exec::{Result, invalid};
use crate::geometry::{Role, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::{Binding, Canonical, Json, Object, Plan, Reads, RoleSpec, Template};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

/// Cached canonical JSON and its lowercase hex SHA-256 digest.
#[derive(Clone, Debug)]
struct Encoded {
    json: Canonical,
    digest: String,
}

/// The template, and each of its instances' parameters, outputs and
/// bindings.
///
/// The full canonical [`json`](Context::json) and [`digest`](Context::digest)
/// are built lazily when requested. Workers receive a slimmed payload
/// (`worker_json` / `worker_digest`) holding only the template id, declared
/// ports, and non-empty instance parameters, because per-window bindings and
/// streams already travel in each run's Arrow tables.
#[derive(Clone, Debug)]
pub struct Context {
    id: String,
    template: Template,
    instances: BTreeMap<String, InstanceContext>,
    full: OnceLock<Encoded>,
    worker: OnceLock<Encoded>,
}

impl PartialEq for Context {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.template == other.template && self.instances == other.instances
    }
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
            .range(crate::plan::InstanceId::new(template, "")..)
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
        Ok(Self {
            id: template.to_owned(),
            template: t.clone(),
            instances,
            full: OnceLock::new(),
            worker: OnceLock::new(),
        })
    }

    fn full_encoded(&self) -> &Encoded {
        self.full.get_or_init(|| {
            let encoded = json!({
                "template": &self.id,
                "definition": self.template.definition().value(),
                "instances": self.instances.iter().map(|(key, i)| (key.clone(), json!({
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
            let digest = crate::plan::sha256_hex(json.as_str().as_bytes());
            Encoded { json, digest }
        })
    }

    fn worker_encoded(&self) -> &Encoded {
        self.worker.get_or_init(|| {
            // Only instances with non-empty parameters need entries in the
            // worker payload; workers default missing instances to `{}` and
            // receive bindings/streams in each run's `inputs` Arrow table.
            let parameters: serde_json::Map<_, _> = self
                .instances
                .iter()
                .filter(|(_, i)| !i.parameters.is_empty())
                .map(|(key, i)| (key.clone(), Json::Object(i.parameters.clone())))
                .collect();
            let ports: Vec<&str> = self.template.ports.iter().map(String::as_str).collect();
            let encoded = json!({
                "template": &self.id,
                "definition": { "ports": ports },
                "parameters": parameters,
            });
            let json = Canonical::new(&encoded);
            let digest = crate::plan::sha256_hex(json.as_str().as_bytes());
            Encoded { json, digest }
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

    /// The canonical JSON for the template's id, definition, and each
    /// instance's parameters, outputs and bindings.
    pub fn json(&self) -> &str {
        self.full_encoded().json.as_str()
    }

    /// The lowercase hex SHA-256 of [`json`](Self::json).
    pub fn digest(&self) -> &str {
        &self.full_encoded().digest
    }

    /// The slim canonical JSON sent to Python workers: template id, declared
    /// ports, and non-empty instance parameters.
    pub(crate) fn worker_json(&self) -> &str {
        self.worker_encoded().json.as_str()
    }

    /// The lowercase hex SHA-256 of [`worker_json`](Self::worker_json).
    pub(crate) fn worker_digest(&self) -> &str {
        &self.worker_encoded().digest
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
