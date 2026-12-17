//! The plan as rows of the three plan tables, and its definitions.

use crate::geometry::{Interval, Time, UNBOUNDED_END, UNBOUNDED_START};
use crate::plan::Json;
use crate::plan::json::{self, Canonical, DecodeError, Decoded};
use crate::plan::model::{Binding, Instance, InstanceId, Plan, Template};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

/// A row of `templates`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TemplateRow {
    /// The template's id.
    pub id: String,
    /// Its function, window, roles and ports.
    pub definition: Canonical,
    /// Its annotations.
    pub annotations: Canonical,
}

/// A row of `instances`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstanceRow {
    /// The template's id.
    pub template: String,
    /// The instance's key.
    pub key: String,
    /// A JSON object.
    pub parameters: Canonical,
    /// Port to stream name.
    pub outputs: BTreeMap<String, String>,
    /// Its annotations.
    pub annotations: Canonical,
    /// The first anchor it is active at, `None` when unbounded.
    pub active_from: Option<Time>,
    /// The first anchor after those it is active at, `None` when unbounded.
    pub active_until: Option<Time>,
}

impl InstanceRow {
    /// `[active_from, active_until)`.
    pub fn active(&self) -> Interval {
        interval(self.active_from, self.active_until)
    }
}

/// `[from, to)`, an omitted end unbounded.
fn interval(from: Option<Time>, to: Option<Time>) -> Interval {
    Interval::new(from.unwrap_or(UNBOUNDED_START), to.unwrap_or(UNBOUNDED_END))
}

/// The ends of `i`, `None` where it is unbounded: what a row stores, and
/// what canonical JSON omits.
fn ends(i: Interval) -> (Option<Time>, Option<Time>) {
    (
        (i.start != UNBOUNDED_START).then_some(i.start),
        (i.end != UNBOUNDED_END).then_some(i.end),
    )
}

/// A row of `bindings`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BindingRow {
    /// The instance's template.
    pub template: String,
    /// The instance's key.
    pub instance: String,
    /// The role.
    pub role: String,
    /// The stream's name.
    pub stream: String,
    /// The span's start, `None` when unbounded.
    pub valid_from: Option<Time>,
    /// The span's end, `None` when unbounded.
    pub valid_to: Option<Time>,
    /// The binding's context.
    pub context: String,
}

impl BindingRow {
    /// The instance the row binds.
    pub fn instance_id(&self) -> InstanceId {
        InstanceId::new(&self.template, &self.instance)
    }

    /// `[valid_from, valid_to)`.
    pub fn span(&self) -> Interval {
        interval(self.valid_from, self.valid_to)
    }
}

impl From<&Binding> for BindingRow {
    fn from(b: &Binding) -> Self {
        let (valid_from, valid_to) = ends(b.span);
        Self {
            template: b.instance.template.clone(),
            instance: b.instance.key.clone(),
            role: b.role.clone(),
            stream: b.stream.clone(),
            valid_from,
            valid_to,
            context: b.context.clone(),
        }
    }
}

impl From<&BindingRow> for Binding {
    fn from(r: &BindingRow) -> Self {
        Self {
            instance: r.instance_id(),
            role: r.role.clone(),
            stream: r.stream.clone(),
            span: r.span(),
            context: r.context.clone(),
        }
    }
}

/// Rows of the three tables. Compared by value: a row is in a set or not.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rows {
    /// Rows of `templates`.
    pub templates: BTreeSet<TemplateRow>,
    /// Rows of `instances`.
    pub instances: BTreeSet<InstanceRow>,
    /// Rows of `bindings`.
    pub bindings: BTreeSet<BindingRow>,
}

impl Rows {
    /// Whether there are no rows.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The number of rows in all three tables.
    pub fn len(&self) -> usize {
        self.templates.len() + self.instances.len() + self.bindings.len()
    }

    /// The rows of `self` that `other` lacks.
    pub fn difference(&self, other: &Rows) -> Rows {
        Rows {
            templates: self
                .templates
                .difference(&other.templates)
                .cloned()
                .collect(),
            instances: self
                .instances
                .difference(&other.instances)
                .cloned()
                .collect(),
            bindings: self.bindings.difference(&other.bindings).cloned().collect(),
        }
    }

    /// Whether `self` and `other` share no row.
    pub fn is_disjoint(&self, other: &Rows) -> bool {
        self.templates.is_disjoint(&other.templates)
            && self.instances.is_disjoint(&other.instances)
            && self.bindings.is_disjoint(&other.bindings)
    }

    /// The rows of `self`, without `ended`, with `added`.
    pub fn apply(&self, ended: &Rows, added: &Rows) -> Rows {
        let mut rows = self.difference(ended);
        rows.templates.extend(added.templates.iter().cloned());
        rows.instances.extend(added.instances.iter().cloned());
        rows.bindings.extend(added.bindings.iter().cloned());
        rows
    }
}

impl Template {
    /// The template row's `definition`: its function, window, roles, ports
    /// but not its annotations.
    pub fn definition(&self) -> Canonical {
        Canonical::new(&json::template(self))
    }
}

impl Plan {
    /// The plan as rows of the three tables.
    pub fn rows(&self) -> Rows {
        Rows {
            templates: self
                .templates
                .iter()
                .map(|(id, t)| TemplateRow {
                    id: id.clone(),
                    definition: t.definition(),
                    annotations: Canonical::new(&t.annotations),
                })
                .collect(),
            instances: self
                .instances
                .iter()
                .map(|(id, i)| {
                    let (active_from, active_until) = ends(i.active);
                    InstanceRow {
                        template: id.template.clone(),
                        key: id.key.clone(),
                        parameters: Canonical::new(&Json::Object(i.parameters.clone())),
                        outputs: i.outputs.clone(),
                        annotations: Canonical::new(&i.annotations),
                        active_from,
                        active_until,
                    }
                })
                .collect(),
            bindings: self.bindings.iter().map(BindingRow::from).collect(),
        }
    }

    /// The plan the rows describe. Refuses rows it cannot decode, and two
    /// rows for one template or one instance. It does not validate the
    /// plan.
    pub fn from_rows(rows: &Rows) -> Decoded<Plan> {
        let mut plan = Plan::default();
        for row in &rows.templates {
            let what = format!("template {:?}", row.id);
            let template = json::decode_template(&row.definition.value(), row.annotations.value())
                .map_err(|e| e.within(&what))?;
            if plan.templates.insert(row.id.clone(), template).is_some() {
                return Err(DecodeError::new(what, "two rows"));
            }
        }
        for row in &rows.instances {
            let id = InstanceId::new(&row.template, &row.key);
            let what = format!("instance {id}");
            let Json::Object(parameters) = row.parameters.value() else {
                return Err(DecodeError::new(what, "parameters must be an object"));
            };
            let instance = Instance {
                parameters,
                outputs: row.outputs.clone(),
                annotations: row.annotations.value(),
                active: row.active(),
            };
            if plan.instances.insert(id, instance).is_some() {
                return Err(DecodeError::new(what, "two rows"));
            }
        }
        plan.bindings = rows.bindings.iter().map(Binding::from).collect();
        Ok(plan)
    }

    /// The definition of `id`: its template's function, window, roles and
    /// ports, and its own parameters and outputs. `None` when the plan has
    /// no such instance or no such template. Its active interval is left
    /// out: which anchors exist does not change what a window computes, so
    /// a change of bounds alone rebuilds nothing it keeps.
    pub fn definition(&self, id: &InstanceId) -> Option<Canonical> {
        let instance = self.instances.get(id)?;
        let template = self.templates.get(&id.template)?;
        Some(Canonical::new(&json!({
            "function": json::function(&template.function),
            "window": json::window(&template.window),
            "roles": json::roles(&template.roles),
            "ports": template.ports,
            "parameters": instance.parameters,
            "outputs": instance.outputs,
        })))
    }

    /// The lowercase hex SHA-256 of the definition of `id`.
    pub fn digest(&self, id: &InstanceId) -> Option<String> {
        let definition = self.definition(id)?;
        Some(crate::plan::sha256_hex(definition.as_str().as_bytes()))
    }
}
