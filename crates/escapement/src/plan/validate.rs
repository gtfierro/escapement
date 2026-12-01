//! The rules a plan must keep, and the graph of its instances.

use crate::geometry::{Role, ShapeError};
use crate::plan::model::{InstanceId, Mode, Plan, Reads, Template};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// Why a plan is refused.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// A name that must not be empty is.
    EmptyName {
        /// Which name, such as "role".
        what: &'static str,
        /// Where, such as "template tank_mean".
        at: String,
    },
    /// A template with no roles.
    NoRoles {
        /// The template.
        template: String,
    },
    /// A template with no ports.
    NoPorts {
        /// The template.
        template: String,
    },
    /// A window or role that geometry refuses.
    Shape {
        /// The template.
        template: String,
        /// The role, when the error is about one.
        role: Option<String>,
        /// What geometry refused.
        error: ShapeError,
    },
    /// An own-ports role that names no port.
    NoOwnPorts {
        /// The template.
        template: String,
        /// The role.
        role: String,
    },
    /// An own-ports role naming a port the template does not have.
    UnknownOwnPort {
        /// The template.
        template: String,
        /// The role.
        role: String,
        /// The port.
        port: String,
    },
    /// A vectorized function on a template that reads its own ports: each
    /// window's input includes the output of the one before.
    VectorizedReadsOwnPorts {
        /// The template.
        template: String,
    },
    /// An instance of a template the plan does not have.
    UnknownTemplate {
        /// The instance.
        instance: InstanceId,
    },
    /// An instance whose outputs do not map exactly its template's ports.
    OutputsMismatch {
        /// The instance.
        instance: InstanceId,
    },
    /// Two outputs naming one stream. Each derived series has exactly one
    /// owner.
    SharedOutput {
        /// The stream.
        stream: String,
        /// Both owners, each an instance and its port. Boxed, to keep the
        /// error small.
        owners: Box<[(InstanceId, String); 2]>,
    },
    /// A binding of an instance the plan does not have.
    UnknownInstance {
        /// The instance.
        instance: InstanceId,
    },
    /// A binding to a role that is not one of the template's bound roles.
    NotABoundRole {
        /// The instance.
        instance: InstanceId,
        /// The role.
        role: String,
    },
    /// A binding whose span holds no time.
    EmptySpan {
        /// The instance.
        instance: InstanceId,
        /// The role.
        role: String,
        /// The stream.
        stream: String,
    },
    /// Two bindings of one stream to one instance and role whose spans
    /// overlap.
    OverlappingBindings {
        /// The instance.
        instance: InstanceId,
        /// The role.
        role: String,
        /// The stream.
        stream: String,
    },
    /// Instances that read each other's output in a cycle: each reads the
    /// one before it, and the first reads the last. A cycle of one is an
    /// instance bound to its own output.
    Cycle {
        /// The instances on the cycle.
        instances: Vec<InstanceId>,
    },
}

impl fmt::Display for Invalid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyName { what, at } => write!(f, "{at}: a {what} must not be empty"),
            Self::NoRoles { template } => write!(f, "template {template:?} has no roles"),
            Self::NoPorts { template } => write!(f, "template {template:?} has no ports"),
            Self::Shape {
                template,
                role: Some(role),
                error,
            } => write!(f, "template {template:?}, role {role:?}: {error}"),
            Self::Shape {
                template,
                role: None,
                error,
            } => write!(f, "template {template:?}: {error}"),
            Self::NoOwnPorts { template, role } => write!(
                f,
                "template {template:?}, role {role:?}: an own-ports role must name a port"
            ),
            Self::UnknownOwnPort {
                template,
                role,
                port,
            } => write!(
                f,
                "template {template:?}, role {role:?}: the template has no port {port:?}"
            ),
            Self::VectorizedReadsOwnPorts { template } => write!(
                f,
                "template {template:?} reads its own ports, so it must be called per window"
            ),
            Self::UnknownTemplate { instance } => {
                write!(f, "instance {instance}: the plan has no such template")
            }
            Self::OutputsMismatch { instance } => write!(
                f,
                "instance {instance}: outputs must map exactly the template's ports"
            ),
            Self::SharedOutput { stream, owners } => {
                let [(a, a_port), (b, b_port)] = &**owners;
                write!(
                    f,
                    "stream {stream:?} is the output of both {a}.{a_port} and {b}.{b_port}"
                )
            }
            Self::UnknownInstance { instance } => {
                write!(
                    f,
                    "a binding names instance {instance}, which the plan does not have"
                )
            }
            Self::NotABoundRole { instance, role } => write!(
                f,
                "instance {instance}: {role:?} is not a role that takes bindings"
            ),
            Self::EmptySpan {
                instance,
                role,
                stream,
            } => write!(
                f,
                "instance {instance}, role {role:?}: the binding of {stream:?} spans no time"
            ),
            Self::OverlappingBindings {
                instance,
                role,
                stream,
            } => write!(
                f,
                "instance {instance}, role {role:?}: two bindings of {stream:?} overlap"
            ),
            Self::Cycle { instances } => {
                f.write_str("instances read each other's output in a cycle: ")?;
                for (i, id) in instances.iter().enumerate() {
                    if i > 0 {
                        f.write_str(" -> ")?;
                    }
                    write!(f, "{id}")?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for Invalid {}

fn nonempty(name: &str, what: &'static str, at: impl FnOnce() -> String) -> Result<(), Invalid> {
    if name.is_empty() {
        Err(Invalid::EmptyName { what, at: at() })
    } else {
        Ok(())
    }
}

fn check_template(id: &str, t: &Template) -> Result<(), Invalid> {
    let at = || format!("template {id:?}");
    nonempty(id, "template id", || "a template".into())?;
    nonempty(&t.function.module, "function module", at)?;
    nonempty(&t.function.name, "function name", at)?;
    nonempty(&t.function.digest, "function digest", at)?;
    if t.roles.is_empty() {
        return Err(Invalid::NoRoles {
            template: id.into(),
        });
    }
    if t.ports.is_empty() {
        return Err(Invalid::NoPorts {
            template: id.into(),
        });
    }
    for port in &t.ports {
        nonempty(port, "port", at)?;
    }
    let names: Vec<&String> = t.roles.keys().collect();
    for (name, spec) in &t.roles {
        nonempty(name, "role", at)?;
        if let Reads::OwnPorts(ports) = &spec.reads {
            if ports.is_empty() {
                return Err(Invalid::NoOwnPorts {
                    template: id.into(),
                    role: name.clone(),
                });
            }
            if let Some(port) = ports.iter().find(|p| !t.ports.contains(*p)) {
                return Err(Invalid::UnknownOwnPort {
                    template: id.into(),
                    role: name.clone(),
                    port: port.clone(),
                });
            }
        }
    }
    let roles: Vec<Role> = t.roles.values().map(|r| r.role()).collect();
    t.window.validate(&roles).map_err(|error| {
        let index = match error {
            ShapeError::NegativeReach { role }
            | ShapeError::NonPositiveMaxAge { role }
            | ShapeError::DrivingOwnPorts { role }
            | ShapeError::OwnPortsSpan { role }
            | ShapeError::UnboundedDrivingLatest { role } => Some(role),
            _ => None,
        };
        Invalid::Shape {
            template: id.into(),
            role: index.map(|i| names[i].clone()),
            error,
        }
    })?;
    let self_reading = t
        .roles
        .values()
        .any(|r| matches!(r.reads, Reads::OwnPorts(_)));
    if self_reading && t.function.mode == Mode::Vectorized {
        return Err(Invalid::VectorizedReadsOwnPorts {
            template: id.into(),
        });
    }
    Ok(())
}

/// The instances of a valid plan, ordered so that each comes after those
/// it reads from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Dag {
    order: Vec<InstanceId>,
    readers: BTreeMap<InstanceId, Vec<InstanceId>>,
    sources: BTreeMap<InstanceId, Vec<InstanceId>>,
    owners: BTreeMap<String, (InstanceId, String)>,
}

impl Dag {
    /// Every instance, each after every instance it reads from. Ties in
    /// (template, key) order, so the order is deterministic.
    pub fn order(&self) -> &[InstanceId] {
        &self.order
    }

    /// The instances that read from `id`, in (template, key) order.
    pub fn readers(&self, id: &InstanceId) -> &[InstanceId] {
        self.readers.get(id).map_or(&[], Vec::as_slice)
    }

    /// The instances `id` reads from, in (template, key) order.
    pub fn sources(&self, id: &InstanceId) -> &[InstanceId] {
        self.sources.get(id).map_or(&[], Vec::as_slice)
    }

    /// The instance and port that output `stream`, if any.
    pub fn owner(&self, stream: &str) -> Option<(&InstanceId, &str)> {
        self.owners
            .get(stream)
            .map(|(id, port)| (id, port.as_str()))
    }
}

impl Plan {
    /// Checks the plan against the design's rules and returns the graph of
    /// its instances. The first broken rule found is reported.
    pub fn validate(&self) -> Result<Dag, Invalid> {
        for (id, template) in &self.templates {
            check_template(id, template)?;
        }

        let mut owners: BTreeMap<String, (InstanceId, String)> = BTreeMap::new();
        for (id, instance) in &self.instances {
            let at = || format!("instance {id}");
            nonempty(&id.key, "instance key", at)?;
            let Some(template) = self.templates.get(&id.template) else {
                return Err(Invalid::UnknownTemplate {
                    instance: id.clone(),
                });
            };
            if !instance.outputs.keys().eq(template.ports.iter()) {
                return Err(Invalid::OutputsMismatch {
                    instance: id.clone(),
                });
            }
            if instance.parameters.keys().any(String::is_empty) {
                return Err(Invalid::EmptyName {
                    what: "parameter name",
                    at: at(),
                });
            }
            for (port, stream) in &instance.outputs {
                nonempty(stream, "output stream", at)?;
                let owner = (id.clone(), port.clone());
                if let Some(first) = owners.insert(stream.clone(), owner.clone()) {
                    return Err(Invalid::SharedOutput {
                        stream: stream.clone(),
                        owners: Box::new([first, owner]),
                    });
                }
            }
        }

        // `self.bindings` is ordered by `(instance, role, stream, span, context)`,
        // so bindings for the same `(instance, role, stream)` are adjacent and
        // ordered by `span.start`. Tracking the previous group's `end` suffices
        // to detect any overlap in O(1) memory.
        let mut prev: Option<(&InstanceId, &str, &str, i64)> = None;
        let mut sources: BTreeMap<InstanceId, BTreeSet<InstanceId>> = BTreeMap::new();
        for b in &self.bindings {
            let Some(template) = self.templates.get(&b.instance.template) else {
                return Err(Invalid::UnknownInstance {
                    instance: b.instance.clone(),
                });
            };
            if !self.instances.contains_key(&b.instance) {
                return Err(Invalid::UnknownInstance {
                    instance: b.instance.clone(),
                });
            }
            if !matches!(
                template.roles.get(&b.role).map(|r| &r.reads),
                Some(Reads::Bound)
            ) {
                return Err(Invalid::NotABoundRole {
                    instance: b.instance.clone(),
                    role: b.role.clone(),
                });
            }
            nonempty(&b.stream, "bound stream", || {
                format!("instance {}", b.instance)
            })?;
            if b.span.is_empty() {
                return Err(Invalid::EmptySpan {
                    instance: b.instance.clone(),
                    role: b.role.clone(),
                    stream: b.stream.clone(),
                });
            }
            match prev {
                Some((inst, role, stream, prev_end))
                    if inst == &b.instance && role == b.role && stream == b.stream =>
                {
                    if b.span.start < prev_end {
                        return Err(Invalid::OverlappingBindings {
                            instance: b.instance.clone(),
                            role: b.role.clone(),
                            stream: b.stream.clone(),
                        });
                    }
                    prev = Some((inst, role, stream, b.span.end));
                }
                _ => {
                    prev = Some((&b.instance, &b.role, &b.stream, b.span.end));
                }
            }
            if let Some((owner, _)) = owners.get(&b.stream) {
                sources
                    .entry(b.instance.clone())
                    .or_default()
                    .insert(owner.clone());
            }
        }

        let mut readers: BTreeMap<InstanceId, BTreeSet<InstanceId>> = BTreeMap::new();
        for (reader, from) in &sources {
            for source in from {
                readers
                    .entry(source.clone())
                    .or_default()
                    .insert(reader.clone());
            }
        }
        let order = topological(self.instances.keys(), &sources, &readers)?;
        let flatten = |m: BTreeMap<InstanceId, BTreeSet<InstanceId>>| {
            m.into_iter()
                .map(|(k, v)| (k, v.into_iter().collect()))
                .collect()
        };
        Ok(Dag {
            order,
            readers: flatten(readers),
            sources: flatten(sources),
            owners,
        })
    }
}

/// Kahn's algorithm, always taking the smallest ready instance. On a cycle,
/// walks back through sources among the instances left over until one
/// repeats, and reports that loop.
fn topological<'a>(
    instances: impl Iterator<Item = &'a InstanceId>,
    sources: &BTreeMap<InstanceId, BTreeSet<InstanceId>>,
    readers: &BTreeMap<InstanceId, BTreeSet<InstanceId>>,
) -> Result<Vec<InstanceId>, Invalid> {
    let mut waiting: BTreeMap<&InstanceId, usize> = instances
        .map(|id| (id, sources.get(id).map_or(0, BTreeSet::len)))
        .collect();
    let mut ready: BTreeSet<&InstanceId> = waiting
        .iter()
        .filter(|(_, n)| **n == 0)
        .map(|(id, _)| *id)
        .collect();
    let mut order = Vec::with_capacity(waiting.len());
    while let Some(id) = ready.pop_first() {
        waiting.remove(id);
        for reader in readers.get(id).into_iter().flatten() {
            let n = waiting.get_mut(reader).expect("a reader is an instance");
            *n -= 1;
            if *n == 0 {
                ready.insert(reader);
            }
        }
        order.push(id.clone());
    }
    let Some((&start, _)) = waiting.first_key_value() else {
        return Ok(order);
    };
    // Every instance left over reads from another left over.
    let mut path = vec![start];
    loop {
        let here = *path.last().expect("nonempty");
        let next = sources[here]
            .iter()
            .find(|s| waiting.contains_key(s))
            .expect("a left-over instance reads from another");
        if let Some(at) = path.iter().position(|p| *p == next) {
            // `path` runs against the flow of data: reverse it so each
            // instance reads the one before it.
            let mut cycle: Vec<InstanceId> = path[at..].iter().map(|id| (*id).clone()).collect();
            cycle.reverse();
            return Err(Invalid::Cycle { instances: cycle });
        }
        path.push(next);
    }
}
