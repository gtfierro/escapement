//! What a plan holds: templates, instances and bindings.

use crate::geometry::{Interval, Reach, Role, Source, Window};
use crate::plan::{Json, Object};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// A complete plan. Order does not matter: two plans with the same
/// templates, instances and bindings are equal.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Plan {
    /// By template id.
    pub templates: BTreeMap<String, Template>,
    /// By template and key.
    pub instances: BTreeMap<InstanceId, Instance>,
    /// Every binding of every instance.
    pub bindings: BTreeSet<Binding>,
}

/// One calculation, declared once.
#[derive(Clone, Debug, PartialEq)]
pub struct Template {
    /// The code that computes it.
    pub function: Function,
    /// Where the windows are anchored and what each owns.
    pub window: Window,
    /// The inputs, by role name.
    pub roles: BTreeMap<String, RoleSpec>,
    /// The names of the outputs.
    pub ports: BTreeSet<String>,
    /// Opaque to the engine. Not part of the definition.
    pub annotations: Json,
}

/// The function's identity, supplied by the caller and opaque to the
/// engine: which code, and its content digest.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Function {
    /// The module that holds the code.
    pub module: String,
    /// The function's name in the module.
    pub name: String,
    /// The caller's digest of the code, such as a SHA-256 in hex.
    pub digest: String,
}

/// A role: how a window reads it, and what it reads.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RoleSpec {
    /// What a window reads from the role.
    pub reach: Reach,
    /// Whether the role's readings decide which windows exist.
    pub driving: bool,
    /// Where the role's readings come from.
    pub reads: Reads,
}

/// Where a role's readings come from.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Reads {
    /// Streams bound to the role.
    Bound,
    /// The instance's own output on these ports, from before each window.
    OwnPorts(BTreeSet<String>),
}

impl RoleSpec {
    /// A `Span` role on bound streams. Driving, as `Span` roles are by
    /// default.
    pub fn span(before: i64, after: i64) -> Self {
        Self {
            reach: Reach::Span { before, after },
            driving: true,
            reads: Reads::Bound,
        }
    }

    /// A `Latest` role on bound streams. Not driving, as `Latest` roles are
    /// by default.
    pub fn latest(max_age: Option<i64>) -> Self {
        Self {
            reach: Reach::Latest { max_age },
            driving: false,
            reads: Reads::Bound,
        }
    }

    /// The same role, declared driving or not.
    pub fn driving(self, driving: bool) -> Self {
        Self { driving, ..self }
    }

    /// The same role, reading the instance's own output on `ports`. It is
    /// then not driving.
    pub fn own_ports<S: Into<String>>(self, ports: impl IntoIterator<Item = S>) -> Self {
        Self {
            driving: false,
            reads: Reads::OwnPorts(ports.into_iter().map(Into::into).collect()),
            ..self
        }
    }

    /// The role as geometry sees it.
    pub fn role(&self) -> Role {
        Role {
            reach: self.reach,
            driving: self.driving,
            source: match self.reads {
                Reads::Bound => Source::Bound,
                Reads::OwnPorts(_) => Source::OwnPorts,
            },
        }
    }
}

/// An instance's name: its template and its key, such as one tank.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstanceId {
    /// The template's id.
    pub template: String,
    /// The instance's key within the template.
    pub key: String,
}

impl InstanceId {
    /// The instance `key` of `template`.
    pub fn new(template: impl Into<String>, key: impl Into<String>) -> Self {
        Self {
            template: template.into(),
            key: key.into(),
        }
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.template, self.key)
    }
}

/// A template applied to one group.
#[derive(Clone, Debug, PartialEq)]
pub struct Instance {
    /// A JSON object the function receives.
    pub parameters: Object,
    /// Each of the template's ports, to the name of the stream it owns.
    pub outputs: BTreeMap<String, String>,
    /// Opaque to the engine. Not part of the definition.
    pub annotations: Json,
    /// The anchors whose windows exist, `[active_from, active_until)`:
    /// a window anchored outside it is never evaluated and owns no output
    /// (`docs/windows.md`, "Existence"). It limits anchors only, so an
    /// eligible window still reads its full look-back and look-ahead.
    /// [`Interval::ALL`] when both bounds are omitted, as in every plan
    /// before temporal control. Not part of the definition: changing it
    /// rebinds the instance rather than redefining it.
    pub active: Interval,
}

impl Default for Instance {
    /// No parameters, outputs or annotations, active at every anchor.
    fn default() -> Self {
        Self {
            parameters: Object::new(),
            outputs: BTreeMap::new(),
            annotations: Json::Null,
            active: Interval::ALL,
        }
    }
}

/// A stream feeds an instance in a role over a span of event time.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Binding {
    /// The instance it feeds.
    pub instance: InstanceId,
    /// The role it feeds.
    pub role: String,
    /// A stream name.
    pub stream: String,
    /// `[valid_from, valid_to)`; the unbounded ends mean no limit.
    pub span: Interval,
    /// Free-form text the function receives with this input.
    pub context: String,
}

impl Binding {
    /// `stream` feeds `instance` as `role` at every time, with no context.
    pub fn new(instance: InstanceId, role: impl Into<String>, stream: impl Into<String>) -> Self {
        Self {
            instance,
            role: role.into(),
            stream: stream.into(),
            span: Interval::ALL,
            context: String::new(),
        }
    }

    /// The same binding over `span`.
    pub fn during(self, span: Interval) -> Self {
        Self { span, ..self }
    }

    /// The same binding with `context`.
    pub fn with_context(self, context: impl Into<String>) -> Self {
        Self {
            context: context.into(),
            ..self
        }
    }
}

impl Instance {
    /// The same instance, active only at anchors in `active`.
    pub fn during(self, active: Interval) -> Self {
        Self { active, ..self }
    }
}

impl Plan {
    /// The bindings of `id`.
    pub fn bindings_of<'a>(
        &'a self,
        id: &InstanceId,
    ) -> impl Iterator<Item = &'a Binding> + use<'a> {
        // `Binding` orders by `instance` first, so the bindings of `id` form a
        // contiguous range starting at the minimum possible binding for `id`.
        let start = Binding {
            instance: id.clone(),
            role: String::new(),
            stream: String::new(),
            span: Interval::new(i64::MIN, i64::MIN),
            context: String::new(),
        };
        let range = self.bindings.range(&start..);
        let id = start.instance;
        range.take_while(move |b| b.instance == id)
    }

    /// Whether an instance has an activity bound: a store must hold them to
    /// activate the plan (`docs/storage.md`, "Tables").
    pub fn bounded(&self) -> bool {
        self.instances.values().any(|i| i.active != Interval::ALL)
    }

    /// Every stream an instance outputs, with its owner and port.
    pub fn outputs(&self) -> impl Iterator<Item = (&str, &InstanceId, &str)> {
        self.instances.iter().flat_map(|(id, instance)| {
            instance
                .outputs
                .iter()
                .map(move |(port, stream)| (stream.as_str(), id, port.as_str()))
        })
    }
}
