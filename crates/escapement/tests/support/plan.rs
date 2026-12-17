//! Random valid plans and edits of them, for property tests here and in the
//! storage contract.
//!
//! Plans are built from raw choices that are repaired into a valid plan:
//! indices are taken modulo what exists, an instance binds only source
//! streams and the outputs of instances made before it, so there is no
//! cycle, and a binding that would overlap an earlier one of the same
//! stream, instance and role is dropped.

use escapement::geometry::{Anchors, Interval, Reach, UNBOUNDED_END, UNBOUNDED_START, Window};
use escapement::plan::{
    Binding, Function, Instance, InstanceId, Json, Object, Plan, RoleSpec, Template,
};
use proptest::prelude::*;
use std::collections::BTreeMap;

/// The source streams plans bind, as well as each other's outputs.
pub const SOURCES: usize = 5;

/// The name of source stream `n`.
pub fn source(n: usize) -> String {
    format!("src:{n}")
}

/// Small JSON values of every kind, nested at most twice.
pub fn json() -> impl Strategy<Value = Json> {
    let leaf = prop_oneof![
        Just(Json::Null),
        any::<bool>().prop_map(Json::Bool),
        (-1000i64..1000).prop_map(Json::from),
        (-1000i32..1000).prop_map(|x| Json::from(f64::from(x) / 8.0)),
        // Floats a database could rewrite: exponents, the smallest, a
        // negative zero, and integers too large for any integer type.
        prop::sample::select(vec![1e16, 1e19, 1e300, -0.0, 0.1, 5e-324, 2.0]).prop_map(Json::from),
        Just(Json::from(u64::MAX)),
        Just(Json::from(i64::MIN)),
        "[a-c\"é ]{0,3}".prop_map(Json::String),
    ];
    leaf.prop_recursive(2, 12, 3, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..3).prop_map(Json::Array),
            prop::collection::btree_map("[a-c]{0,2}", inner, 0..3)
                .prop_map(|m| Json::Object(m.into_iter().collect())),
        ]
    })
}

/// Small JSON objects with nonempty keys, as parameters are.
pub fn parameters() -> impl Strategy<Value = Object> {
    prop::collection::btree_map("[a-d]{1,2}", json(), 0..3).prop_map(|m| m.into_iter().collect())
}

fn window() -> impl Strategy<Value = Window> {
    prop_oneof![
        Just(Window::instant()),
        (-50i64..50, 1i64..30).prop_map(|(o, s)| Window::grid_points(o, s).unwrap()),
        (-50i64..50, 1i64..30).prop_map(|(o, s)| Window::buckets(o, s).unwrap()),
    ]
}

fn bound_role() -> impl Strategy<Value = RoleSpec> {
    prop_oneof![
        (0i64..20, 0i64..20, any::<bool>()).prop_map(|(b, a, d)| RoleSpec::span(b, a).driving(d)),
        (prop::option::of(1i64..40), any::<bool>())
            .prop_map(|(m, d)| RoleSpec::latest(m).driving(d)),
    ]
}

fn own_reach() -> impl Strategy<Value = Reach> {
    prop_oneof![
        (1i64..20).prop_map(|before| Reach::Span { before, after: 0 }),
        prop::option::of(1i64..40).prop_map(|max_age| Reach::Latest { max_age }),
    ]
}

/// The choices one template is built from.
#[derive(Clone, Debug)]
struct RawTemplate {
    window: Window,
    roles: Vec<RoleSpec>,
    ports: usize,
    own: Option<(Reach, u8)>,
    annotations: Json,
    digest: u8,
}

fn raw_template() -> impl Strategy<Value = RawTemplate> {
    (
        window(),
        prop::collection::vec(bound_role(), 1..4),
        1usize..4,
        prop::option::of((own_reach(), any::<u8>())),
        json(),
        0u8..3,
    )
        .prop_map(
            |(window, roles, ports, own, annotations, digest)| RawTemplate {
                window,
                roles,
                ports,
                own,
                annotations,
                digest,
            },
        )
}

fn port(n: usize) -> String {
    format!("p{n}")
}

/// The template a raw choice describes, repaired to be valid.
fn template(raw: RawTemplate) -> Template {
    let grid = !matches!(raw.window.anchors(), Anchors::Instant);
    let mut roles: BTreeMap<String, RoleSpec> = BTreeMap::new();
    for (i, mut role) in raw.roles.into_iter().enumerate() {
        // The first role drives, so some role does.
        if i == 0 {
            role.driving = true;
        }
        if role.driving && grid && role.reach == (Reach::Latest { max_age: None }) {
            role.reach = Reach::Latest { max_age: Some(10) };
        }
        roles.insert(format!("r{i}"), role);
    }
    let ports: Vec<String> = (0..raw.ports).map(port).collect();
    if let Some((reach, mask)) = raw.own {
        let mut read: Vec<&String> = ports
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, p)| p)
            .collect();
        if read.is_empty() {
            read.push(&ports[0]);
        }
        let role = RoleSpec {
            reach,
            driving: false,
            reads: escapement::plan::Reads::Bound,
        };
        roles.insert("own".into(), role.own_ports(read.into_iter().cloned()));
    }
    Template {
        function: Function {
            module: "module".into(),
            name: "function".into(),
            digest: format!("digest-{}", raw.digest),
        },
        window: raw.window,
        roles,
        ports: ports.into_iter().collect(),
        annotations: raw.annotations,
    }
}

/// The output stream of `id` on `port`.
pub fn output(id: &InstanceId, port: &str) -> String {
    format!("out:{}/{}/{port}", id.template, id.key)
}

/// A span with small, possibly unbounded, ends.
pub fn span() -> impl Strategy<Value = Interval> {
    (prop::option::of(-60i64..60), prop::option::of(1i64..80)).prop_map(|(from, len)| {
        let start = from.unwrap_or(UNBOUNDED_START);
        let end = len.map_or(UNBOUNDED_END, |len| from.unwrap_or(-60) + len);
        Interval::new(start, end)
    })
}

#[derive(Clone, Debug)]
struct RawBinding {
    instance: usize,
    role: usize,
    stream: usize,
    span: Interval,
    context: u8,
}

fn raw_binding() -> impl Strategy<Value = RawBinding> {
    (
        any::<usize>(),
        any::<usize>(),
        any::<usize>(),
        span(),
        0u8..3,
    )
        .prop_map(|(instance, role, stream, span, context)| RawBinding {
            instance,
            role,
            stream,
            span,
            context,
        })
}

/// Adds `binding` unless the plan already binds the same stream to the same
/// instance and role at an overlapping time. Returns whether it did.
pub fn bind(plan: &mut Plan, binding: Binding) -> bool {
    let overlaps = plan.bindings.iter().any(|b| {
        b.instance == binding.instance
            && b.role == binding.role
            && b.stream == binding.stream
            && b.span.meets(&binding.span)
    });
    !overlaps && plan.bindings.insert(binding)
}

/// The roles of `id`'s template that take bindings.
pub fn bound_roles(plan: &Plan, id: &InstanceId) -> Vec<String> {
    plan.templates[&id.template]
        .roles
        .iter()
        .filter(|(_, r)| r.reads == escapement::plan::Reads::Bound)
        .map(|(name, _)| name.clone())
        .collect()
}

/// Random valid plans: up to four templates of every window kind, up to
/// eight instances, and their bindings, some to each other's outputs.
pub fn plans() -> impl Strategy<Value = Plan> {
    (
        prop::collection::vec(raw_template(), 1..5),
        prop::collection::vec((any::<usize>(), parameters(), json()), 0..9),
        prop::collection::vec(raw_binding(), 0..24),
    )
        .prop_map(|(templates, instances, bindings)| {
            let mut plan = Plan::default();
            let ids: Vec<String> = (0..templates.len()).map(|i| format!("t{i}")).collect();
            for (id, raw) in ids.iter().zip(templates) {
                plan.templates.insert(id.clone(), template(raw));
            }
            // In the order made, which is the order they may read each other.
            let mut made: Vec<InstanceId> = Vec::new();
            for (k, (t, parameters, annotations)) in instances.into_iter().enumerate() {
                let id = InstanceId::new(&ids[t % ids.len()], format!("k{k}"));
                let outputs = plan.templates[&id.template]
                    .ports
                    .iter()
                    .map(|p| (p.clone(), output(&id, p)))
                    .collect();
                plan.instances.insert(
                    id.clone(),
                    Instance {
                        parameters,
                        outputs,
                        annotations,
                        ..Default::default()
                    },
                );
                made.push(id);
            }
            if made.is_empty() {
                return plan;
            }
            for raw in bindings {
                let i = raw.instance % made.len();
                let id = &made[i];
                let roles = bound_roles(&plan, id);
                let earlier: Vec<String> = made[..i]
                    .iter()
                    .flat_map(|e| plan.instances[e].outputs.values().cloned())
                    .collect();
                let n = raw.stream % (SOURCES + earlier.len());
                let stream = if n < SOURCES {
                    source(n)
                } else {
                    earlier[n - SOURCES].clone()
                };
                let binding = Binding::new(id.clone(), &roles[raw.role % roles.len()], stream)
                    .during(raw.span)
                    .with_context(format!("c{}", raw.context));
                bind(&mut plan, binding);
            }
            plan
        })
}

/// One change to a plan. Indices are taken modulo what exists.
#[derive(Clone, Debug)]
pub enum Edit {
    /// Sets a parameter of an instance: a redefinition.
    Parameter(usize, String, Json),
    /// Replaces an instance's annotations.
    InstanceAnnotations(usize, Json),
    /// Replaces a template's annotations.
    TemplateAnnotations(usize, Json),
    /// Changes a template's function digest: a redefinition of its
    /// instances.
    Function(usize),
    /// Renames an instance's output stream on its first port.
    Output(usize),
    /// Removes an instance and its bindings.
    RemoveInstance(usize),
    /// Removes a binding.
    Unbind(usize),
    /// Binds a source stream to an instance.
    Bind(usize, usize, usize, Interval),
    /// Ends a binding at a time and binds the same stream again from then
    /// with another context, as when a sensor is recalibrated.
    Split(usize, i64),
    /// Adds an instance of a template, binding a source stream to each of
    /// its roles.
    AddInstance(usize, Object),
    /// Sets an instance's active interval: narrows, widens, moves or
    /// removes its bounds. Only [`bounded_edits`] makes these, since
    /// PostgreSQL stores refuse bounds.
    Active(usize, Interval),
}

/// Random edits.
pub fn edits() -> impl Strategy<Value = Vec<Edit>> {
    let edit = prop_oneof![
        (any::<usize>(), "[a-d]{1,2}", json()).prop_map(|(i, k, v)| Edit::Parameter(i, k, v)),
        (any::<usize>(), json()).prop_map(|(i, v)| Edit::InstanceAnnotations(i, v)),
        (any::<usize>(), json()).prop_map(|(i, v)| Edit::TemplateAnnotations(i, v)),
        any::<usize>().prop_map(Edit::Function),
        any::<usize>().prop_map(Edit::Output),
        any::<usize>().prop_map(Edit::RemoveInstance),
        any::<usize>().prop_map(Edit::Unbind),
        (any::<usize>(), any::<usize>(), 0..SOURCES, span())
            .prop_map(|(i, r, s, span)| Edit::Bind(i, r, s, span)),
        (any::<usize>(), -60i64..60).prop_map(|(i, t)| Edit::Split(i, t)),
        (any::<usize>(), parameters()).prop_map(|(t, p)| Edit::AddInstance(t, p)),
    ];
    prop::collection::vec(edit, 0..5)
}

/// An instance's active interval: unbounded about half the time, otherwise
/// a [`span`] that may be open at either end.
pub fn activity() -> impl Strategy<Value = Interval> {
    prop_oneof![1 => Just(Interval::ALL), 1 => span()]
}

/// [`edits`], and changes to instances' active intervals.
pub fn bounded_edits() -> impl Strategy<Value = Vec<Edit>> {
    let edit = prop_oneof![
        2 => edits(),
        1 => prop::collection::vec(
            (any::<usize>(), activity()).prop_map(|(i, a)| Edit::Active(i, a)),
            1..3
        ),
    ];
    prop::collection::vec(edit, 1..3).prop_map(|e| e.concat())
}

/// [`plans`] whose instances may have activity bounds.
pub fn bounded_plans() -> impl Strategy<Value = Plan> {
    (plans(), prop::collection::vec(activity(), 9)).prop_map(|(mut plan, bounds)| {
        for (instance, active) in plan.instances.values_mut().zip(bounds) {
            instance.active = active;
        }
        plan
    })
}

fn nth<K: Clone, V>(map: &BTreeMap<K, V>, i: usize) -> Option<K> {
    (!map.is_empty()).then(|| map.keys().nth(i % map.len()).expect("in range").clone())
}

/// `plan` with `edits` applied. A valid plan stays valid.
pub fn apply(plan: &Plan, edits: &[Edit]) -> Plan {
    let mut plan = plan.clone();
    for (n, edit) in edits.iter().enumerate() {
        match edit {
            Edit::Parameter(i, key, value) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    let parameters = &mut plan.instances.get_mut(&id).expect("exists").parameters;
                    parameters.insert(key.clone(), value.clone());
                }
            }
            Edit::InstanceAnnotations(i, value) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    plan.instances.get_mut(&id).expect("exists").annotations = value.clone();
                }
            }
            Edit::TemplateAnnotations(i, value) => {
                if let Some(id) = nth(&plan.templates, *i) {
                    plan.templates.get_mut(&id).expect("exists").annotations = value.clone();
                }
            }
            Edit::Function(i) => {
                if let Some(id) = nth(&plan.templates, *i) {
                    plan.templates.get_mut(&id).expect("exists").function.digest += "'";
                }
            }
            Edit::Output(i) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    // Readers of the old name now read a stream nobody
                    // outputs, which is allowed.
                    let outputs = &mut plan.instances.get_mut(&id).expect("exists").outputs;
                    if let Some(stream) = outputs.values_mut().next() {
                        stream.push_str(&format!("#{n}"));
                    }
                }
            }
            Edit::RemoveInstance(i) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    plan.instances.remove(&id);
                    plan.bindings.retain(|b| b.instance != id);
                }
            }
            Edit::Unbind(i) => {
                if !plan.bindings.is_empty() {
                    let b = plan.bindings.iter().nth(i % plan.bindings.len()).cloned();
                    plan.bindings.remove(&b.expect("in range"));
                }
            }
            Edit::Bind(i, r, s, span) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    let roles = bound_roles(&plan, &id);
                    let b = Binding::new(id, &roles[r % roles.len()], source(*s)).during(*span);
                    bind(&mut plan, b);
                }
            }
            Edit::Split(i, t) => {
                if plan.bindings.is_empty() {
                    continue;
                }
                let b = plan.bindings.iter().nth(i % plan.bindings.len()).cloned();
                let b = b.expect("in range");
                if b.span.start < *t && *t < b.span.end {
                    plan.bindings.remove(&b);
                    let before = Interval::new(b.span.start, *t);
                    let after = Interval::new(*t, b.span.end);
                    let context = format!("{}+", b.context);
                    plan.bindings.insert(b.clone().during(before));
                    plan.bindings.insert(b.during(after).with_context(context));
                }
            }
            Edit::Active(i, active) => {
                if let Some(id) = nth(&plan.instances, *i) {
                    plan.instances.get_mut(&id).expect("exists").active = *active;
                }
            }
            Edit::AddInstance(t, parameters) => {
                if let Some(template) = nth(&plan.templates, *t) {
                    let id = InstanceId::new(&template, format!("new{n}"));
                    if plan.instances.contains_key(&id) {
                        continue;
                    }
                    let outputs = plan.templates[&template]
                        .ports
                        .iter()
                        .map(|p| (p.clone(), output(&id, p)))
                        .collect();
                    plan.instances.insert(
                        id.clone(),
                        Instance {
                            parameters: parameters.clone(),
                            outputs,
                            annotations: Json::Null,
                            ..Default::default()
                        },
                    );
                    for (k, role) in bound_roles(&plan, &id).into_iter().enumerate() {
                        bind(
                            &mut plan,
                            Binding::new(id.clone(), role, source(k % SOURCES)),
                        );
                    }
                }
            }
        }
    }
    plan
}

/// `plan` without bindings of the generator's output streams, named
/// `out:`, that no instance of it outputs. An edit that removes an instance
/// or renames an output leaves its readers bound to a derived stream that
/// nothing maintains, which a store refuses.
pub fn fit(mut plan: Plan) -> Plan {
    let outputs: std::collections::BTreeSet<String> =
        plan.outputs().map(|(s, _, _)| s.to_owned()).collect();
    plan.bindings
        .retain(|b| !b.stream.starts_with("out:") || outputs.contains(&b.stream));
    plan
}

/// A random valid plan and a random edit of it.
pub fn plan_and_edit() -> impl Strategy<Value = (Plan, Plan)> {
    (plans(), edits()).prop_map(|(p, e)| {
        let q = apply(&p, &e);
        (p, q)
    })
}
