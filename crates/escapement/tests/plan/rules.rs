//! Each rule a plan must keep, the design's examples, and the plan cases of
//! the current engine's tests.

use escapement::geometry::{Interval, IntervalSet, Reach, ShapeError, Window};
use escapement::plan::{
    Binding, Class, Freshness, Function, Instance, InstanceId, Invalid, Json, Mode, Plan, Reads,
    RoleSpec, Template, compare,
};
use serde_json::json;

const MINUTE: i64 = 60_000_000_000;
/// 2026-03-01, midnight UTC, in nanoseconds.
const MARCH_1: i64 = 1_772_323_200 * 1_000_000_000;

fn function(name: &str) -> Function {
    Function {
        module: "tanks.py".into(),
        name: name.into(),
        digest: "3f2a".into(),
        mode: Mode::PerWindow,
    }
}

fn template(roles: &[(&str, RoleSpec)], ports: &[&str]) -> Template {
    Template {
        function: function("f"),
        window: Window::buckets(0, MINUTE).unwrap(),
        roles: roles
            .iter()
            .map(|(n, r)| (n.to_string(), r.clone()))
            .collect(),
        ports: ports.iter().map(|p| p.to_string()).collect(),
        freshness: Freshness::Synchronous,
        annotations: Json::Null,
    }
}

fn id(template: &str, key: &str) -> InstanceId {
    InstanceId::new(template, key)
}

/// An instance owning `urn:{template}/{key}/{port}` for each port.
fn instance(plan: &Plan, id: &InstanceId) -> Instance {
    Instance {
        outputs: plan.templates[&id.template]
            .ports
            .iter()
            .map(|p| (p.clone(), format!("urn:{}/{}/{p}", id.template, id.key)))
            .collect(),
        ..Instance::default()
    }
}

fn add(plan: &mut Plan, id: &InstanceId) {
    let i = instance(plan, id);
    plan.instances.insert(id.clone(), i);
}

/// The design's example: the mean temperature of each of two tanks every
/// minute, tank A with two probes and tank B with one.
fn tanks() -> Plan {
    let mut plan = Plan::default();
    let mut t = template(&[("temperature", RoleSpec::span(0, 0))], &["mean"]);
    t.function = function("mean_temperature");
    plan.templates.insert("tank_mean".into(), t);
    for key in ["tank_a", "tank_b"] {
        add(&mut plan, &id("tank_mean", key));
    }
    for (key, probe) in [("tank_a", 1), ("tank_a", 2), ("tank_b", 3)] {
        plan.bindings.insert(Binding::new(
            id("tank_mean", key),
            "temperature",
            format!("urn:probe_{probe}"),
        ));
    }
    plan
}

fn refused(plan: &Plan) -> Invalid {
    plan.validate().expect_err("the plan is refused")
}

// The design's examples.

#[test]
fn the_tank_example_is_valid() {
    let dag = tanks().validate().unwrap();
    assert_eq!(
        dag.order(),
        [id("tank_mean", "tank_a"), id("tank_mean", "tank_b")]
    );
    assert_eq!(
        dag.owner("urn:tank_mean/tank_a/mean"),
        Some((&id("tank_mean", "tank_a"), "mean"))
    );
    assert_eq!(dag.owner("urn:probe_1"), None);
}

#[test]
fn moving_a_probe_rebinds_both_tanks_from_the_day_it_moves() {
    let active = tanks();
    let mut moved = active.clone();
    let (a, b) = (id("tank_mean", "tank_a"), id("tank_mean", "tank_b"));
    let probe_2 = Binding::new(a.clone(), "temperature", "urn:probe_2");
    moved.bindings.remove(&probe_2);
    moved
        .bindings
        .insert(probe_2.during(Interval::new(i64::MIN, MARCH_1)));
    moved.bindings.insert(
        Binding::new(b.clone(), "temperature", "urn:probe_2")
            .during(Interval::new(MARCH_1, i64::MAX)),
    );
    moved.validate().unwrap();

    let c = compare(&active, &moved);
    assert_eq!(c.instances[&a], Class::Rebound);
    assert_eq!(c.instances[&b], Class::Rebound);
    assert_eq!((c.ended.len(), c.added.len()), (1, 2));
    let from_march = IntervalSet::from(Interval::new(MARCH_1, i64::MAX));
    for tank in [&a, &b] {
        let spans = c.rebound_spans(tank);
        assert_eq!(spans.len(), 1);
        assert_eq!(spans["temperature"], from_march, "{tank}");
    }
}

#[test]
fn a_third_tank_adds_an_instance_and_its_bindings_only() {
    let active = tanks();
    let mut more = active.clone();
    let c_tank = id("tank_mean", "tank_c");
    add(&mut more, &c_tank);
    more.bindings
        .insert(Binding::new(c_tank.clone(), "temperature", "urn:probe_4"));
    let c = compare(&active, &more);
    assert_eq!(c.instances[&c_tank], Class::New);
    assert_eq!(c.of(Class::Unchanged).count(), 2);
    assert!(c.ended.is_empty());
    assert_eq!(
        (
            c.added.templates.len(),
            c.added.instances.len(),
            c.added.bindings.len()
        ),
        (0, 1, 1)
    );
}

#[test]
fn a_running_total_reads_its_own_output_and_cannot_be_vectorized() {
    let mut plan = Plan::default();
    let mut t = template(
        &[
            ("flow", RoleSpec::span(0, 0)),
            ("previous", RoleSpec::latest(None).own_ports(["total"])),
        ],
        &["total"],
    );
    t.window = Window::instant();
    plan.templates.insert("running_total".into(), t);
    let meter = id("running_total", "meter");
    add(&mut plan, &meter);
    plan.bindings
        .insert(Binding::new(meter.clone(), "flow", "urn:flow"));
    plan.validate().unwrap();

    plan.templates
        .get_mut("running_total")
        .unwrap()
        .function
        .mode = Mode::Vectorized;
    assert_eq!(
        refused(&plan),
        Invalid::VectorizedReadsOwnPorts {
            template: "running_total".into()
        }
    );
}

#[test]
fn a_setpoint_is_read_as_of_each_window() {
    let mut plan = Plan::default();
    plan.templates.insert(
        "error".into(),
        template(
            &[
                ("measured", RoleSpec::span(0, 0)),
                ("setpoint", RoleSpec::latest(Some(3_600 * 1_000_000_000))),
            ],
            &["error"],
        ),
    );
    let loop_1 = id("error", "loop_1");
    add(&mut plan, &loop_1);
    plan.bindings
        .insert(Binding::new(loop_1.clone(), "measured", "urn:pv"));
    plan.bindings
        .insert(Binding::new(loop_1.clone(), "setpoint", "urn:sp"));
    plan.validate().unwrap();
}

// One test per rule.

#[test]
fn empty_names_are_refused() {
    type Change = Box<dyn Fn(&mut Plan)>;
    let cases: Vec<(&str, Change)> = vec![
        (
            "template id",
            Box::new(|p| {
                let t = p.templates.remove("tank_mean").unwrap();
                p.templates.insert(String::new(), t);
            }),
        ),
        (
            "instance key",
            Box::new(|p| {
                let i = p.instances.remove(&id("tank_mean", "tank_b")).unwrap();
                p.instances.insert(id("tank_mean", ""), i);
                p.bindings.retain(|b| b.instance.key != "tank_b");
            }),
        ),
        (
            "function module",
            Box::new(|p| {
                p.templates
                    .get_mut("tank_mean")
                    .unwrap()
                    .function
                    .module
                    .clear()
            }),
        ),
        (
            "function name",
            Box::new(|p| {
                p.templates
                    .get_mut("tank_mean")
                    .unwrap()
                    .function
                    .name
                    .clear()
            }),
        ),
        (
            "function digest",
            Box::new(|p| {
                p.templates
                    .get_mut("tank_mean")
                    .unwrap()
                    .function
                    .digest
                    .clear()
            }),
        ),
        (
            "role",
            Box::new(|p| {
                p.templates
                    .get_mut("tank_mean")
                    .unwrap()
                    .roles
                    .insert(String::new(), RoleSpec::span(0, 0));
            }),
        ),
        (
            "port",
            Box::new(|p| {
                p.templates
                    .get_mut("tank_mean")
                    .unwrap()
                    .ports
                    .insert(String::new());
            }),
        ),
        (
            "output stream",
            Box::new(|p| {
                let outputs = &mut p
                    .instances
                    .get_mut(&id("tank_mean", "tank_a"))
                    .unwrap()
                    .outputs;
                outputs.insert("mean".into(), String::new());
            }),
        ),
        (
            "bound stream",
            Box::new(|p| {
                p.bindings
                    .insert(Binding::new(id("tank_mean", "tank_a"), "temperature", ""));
            }),
        ),
        (
            "parameter name",
            Box::new(|p| {
                let i = p.instances.get_mut(&id("tank_mean", "tank_a")).unwrap();
                i.parameters.insert(String::new(), json!(1));
            }),
        ),
    ];
    for (name, change) in cases {
        let mut plan = tanks();
        change(&mut plan);
        match refused(&plan) {
            Invalid::EmptyName { what, .. } => assert_eq!(what, name),
            other => panic!("{name}: refused for {other}"),
        }
    }
}

#[test]
fn a_template_needs_roles_and_ports() {
    let mut plan = tanks();
    plan.templates.get_mut("tank_mean").unwrap().roles.clear();
    plan.bindings.clear();
    assert!(matches!(refused(&plan), Invalid::NoRoles { .. }));
    let mut plan = tanks();
    plan.templates.get_mut("tank_mean").unwrap().ports.clear();
    plan.instances.values_mut().for_each(|i| i.outputs.clear());
    assert!(matches!(refused(&plan), Invalid::NoPorts { .. }));
}

#[test]
fn geometry_refusals_name_the_role() {
    let own = |reach| RoleSpec {
        reach,
        driving: false,
        reads: Reads::OwnPorts(["mean".to_string()].into()),
    };
    let cases = [
        (
            RoleSpec::span(-1, 0),
            Some("x"),
            ShapeError::NegativeReach { role: 1 },
        ),
        (
            RoleSpec::latest(Some(0)),
            Some("x"),
            ShapeError::NonPositiveMaxAge { role: 1 },
        ),
        (
            RoleSpec::latest(None).driving(true),
            Some("x"),
            ShapeError::UnboundedDrivingLatest { role: 1 },
        ),
        (
            own(Reach::Span {
                before: 5,
                after: 1,
            }),
            Some("x"),
            ShapeError::OwnPortsSpan { role: 1 },
        ),
        (
            RoleSpec {
                driving: true,
                ..own(Reach::Latest { max_age: Some(5) })
            },
            Some("x"),
            ShapeError::DrivingOwnPorts { role: 1 },
        ),
    ];
    for (role, name, error) in cases {
        let mut plan = tanks();
        // "x" sorts after "temperature", so it is role 1.
        plan.templates
            .get_mut("tank_mean")
            .unwrap()
            .roles
            .insert("x".into(), role);
        assert_eq!(
            refused(&plan),
            Invalid::Shape {
                template: "tank_mean".into(),
                role: name.map(String::from),
                error,
            }
        );
    }
    let mut plan = tanks();
    let roles = &mut plan.templates.get_mut("tank_mean").unwrap().roles;
    roles.insert("temperature".into(), RoleSpec::span(0, 0).driving(false));
    assert_eq!(
        refused(&plan),
        Invalid::Shape {
            template: "tank_mean".into(),
            role: None,
            error: ShapeError::NoDrivingRole,
        }
    );
}

#[test]
fn own_ports_roles_must_name_ports_the_template_has() {
    for (ports, expected) in [(vec![], "none"), (vec!["median"], "unknown")] {
        let mut plan = tanks();
        let role = RoleSpec::latest(None).own_ports(ports);
        let roles = &mut plan.templates.get_mut("tank_mean").unwrap().roles;
        roles.insert("previous".into(), role);
        match (refused(&plan), expected) {
            (Invalid::NoOwnPorts { role, .. }, "none") => assert_eq!(role, "previous"),
            (Invalid::UnknownOwnPort { port, .. }, "unknown") => assert_eq!(port, "median"),
            (other, _) => panic!("{expected}: refused for {other}"),
        }
    }
}

#[test]
fn an_instance_needs_its_template_and_exactly_its_ports() {
    let mut plan = tanks();
    let stray = id("nonesuch", "x");
    plan.instances.insert(stray.clone(), Instance::default());
    assert_eq!(refused(&plan), Invalid::UnknownTemplate { instance: stray });

    for outputs in [vec![], vec!["mean", "max"], vec!["max"]] {
        let mut plan = tanks();
        let a = id("tank_mean", "tank_a");
        plan.instances.get_mut(&a).unwrap().outputs = outputs
            .iter()
            .map(|p| (p.to_string(), format!("urn:{p}")))
            .collect();
        assert_eq!(
            refused(&plan),
            Invalid::OutputsMismatch { instance: a },
            "{outputs:?}"
        );
    }
}

#[test]
fn each_derived_series_has_one_owner() {
    // Two instances.
    let mut plan = tanks();
    let shared = "urn:tank_mean/tank_a/mean".to_string();
    let b = id("tank_mean", "tank_b");
    plan.instances
        .get_mut(&b)
        .unwrap()
        .outputs
        .insert("mean".into(), shared.clone());
    assert_eq!(
        refused(&plan),
        Invalid::SharedOutput {
            stream: shared,
            owners: Box::new([
                (id("tank_mean", "tank_a"), "mean".into()),
                (b, "mean".into())
            ]),
        }
    );
    // Two ports of one instance.
    let mut plan = tanks();
    plan.templates
        .get_mut("tank_mean")
        .unwrap()
        .ports
        .insert("other".into());
    for i in plan.instances.values_mut() {
        let mean = i.outputs["mean"].clone();
        i.outputs.insert("other".into(), mean);
    }
    assert!(matches!(refused(&plan), Invalid::SharedOutput { .. }));
}

#[test]
fn a_binding_needs_an_instance_and_a_bound_role() {
    let mut plan = tanks();
    let ghost = id("tank_mean", "tank_z");
    plan.bindings
        .insert(Binding::new(ghost.clone(), "temperature", "urn:probe_9"));
    assert_eq!(refused(&plan), Invalid::UnknownInstance { instance: ghost });

    let mut plan = tanks();
    let a = id("tank_mean", "tank_a");
    plan.bindings
        .insert(Binding::new(a.clone(), "pressure", "urn:probe_9"));
    assert_eq!(
        refused(&plan),
        Invalid::NotABoundRole {
            instance: a.clone(),
            role: "pressure".into()
        }
    );

    let mut plan = tanks();
    let roles = &mut plan.templates.get_mut("tank_mean").unwrap().roles;
    roles.insert(
        "previous".into(),
        RoleSpec::latest(None).own_ports(["mean"]),
    );
    plan.validate().unwrap();
    plan.bindings
        .insert(Binding::new(a.clone(), "previous", "urn:probe_9"));
    assert_eq!(
        refused(&plan),
        Invalid::NotABoundRole {
            instance: a,
            role: "previous".into()
        }
    );
}

#[test]
fn a_binding_spans_some_time() {
    let mut plan = tanks();
    let b = Binding::new(id("tank_mean", "tank_a"), "temperature", "urn:probe_9")
        .during(Interval::new(MARCH_1, MARCH_1));
    plan.bindings.insert(b);
    assert!(matches!(refused(&plan), Invalid::EmptySpan { .. }));
}

#[test]
fn one_stream_binds_one_role_once_at_a_time() {
    let a = id("tank_mean", "tank_a");
    let probe = |span, context: &str| {
        Binding::new(a.clone(), "temperature", "urn:probe_1")
            .during(span)
            .with_context(context)
    };
    // Overlapping spans are refused, whatever the contexts.
    for context in ["", "unit=K"] {
        let mut plan = tanks();
        plan.bindings
            .insert(probe(Interval::new(MARCH_1, i64::MAX), context));
        assert_eq!(
            refused(&plan),
            Invalid::OverlappingBindings {
                instance: a.clone(),
                role: "temperature".into(),
                stream: "urn:probe_1".into(),
            }
        );
    }
    // Adjacent spans are not, so a recalibration is two rows.
    let mut plan = tanks();
    plan.bindings.remove(&probe(Interval::ALL, ""));
    plan.bindings
        .insert(probe(Interval::new(i64::MIN, MARCH_1), ""));
    plan.bindings
        .insert(probe(Interval::new(MARCH_1, i64::MAX), "offset=0.3"));
    plan.validate().unwrap();
}

#[test]
fn an_instance_bound_to_its_own_output_is_a_cycle_of_one() {
    let mut plan = tanks();
    let a = id("tank_mean", "tank_a");
    plan.bindings.insert(Binding::new(
        a.clone(),
        "temperature",
        "urn:tank_mean/tank_a/mean",
    ));
    assert_eq!(refused(&plan), Invalid::Cycle { instances: vec![a] });
}

#[test]
fn a_cycle_is_named_in_the_order_data_flows() {
    // site reads both tanks; tank_b reads site: tank_b -> site -> tank_b.
    let mut plan = tanks();
    plan.templates.insert(
        "site_mean".into(),
        template(&[("tank", RoleSpec::span(0, 0))], &["mean"]),
    );
    let site = id("site_mean", "site");
    add(&mut plan, &site);
    for tank in ["tank_a", "tank_b"] {
        plan.bindings.insert(Binding::new(
            site.clone(),
            "tank",
            format!("urn:tank_mean/{tank}/mean"),
        ));
    }
    let dag = plan.validate().unwrap();
    assert_eq!(dag.order().last(), Some(&site));
    assert_eq!(
        dag.sources(&site),
        [id("tank_mean", "tank_a"), id("tank_mean", "tank_b")]
    );
    assert_eq!(
        dag.readers(&id("tank_mean", "tank_a")),
        std::slice::from_ref(&site)
    );

    let b = id("tank_mean", "tank_b");
    plan.bindings.insert(Binding::new(
        b.clone(),
        "temperature",
        "urn:site_mean/site/mean",
    ));
    let Invalid::Cycle { instances } = refused(&plan) else {
        panic!("a cycle");
    };
    // Each reads the one before it, and the first reads the last.
    assert_eq!(instances.len(), 2);
    let i = instances.iter().position(|x| *x == b).unwrap();
    assert_eq!(instances[(i + 1) % 2], site);
}

#[test]
fn an_asynchronous_instance_still_counts_for_cycles() {
    let mut plan = tanks();
    plan.templates.get_mut("tank_mean").unwrap().freshness = Freshness::Asynchronous;
    let a = id("tank_mean", "tank_a");
    plan.bindings
        .insert(Binding::new(a, "temperature", "urn:tank_mean/tank_b/mean"));
    plan.bindings.insert(Binding::new(
        id("tank_mean", "tank_b"),
        "temperature",
        "urn:tank_mean/tank_a/mean",
    ));
    assert!(matches!(refused(&plan), Invalid::Cycle { .. }));
}

// The current engine's plan tests.

/// `rejects_cycles_conflicting_outputs_and_ambiguous_context`: covered by
/// `each_derived_series_has_one_owner`,
/// `an_instance_bound_to_its_own_output_is_a_cycle_of_one` and
/// `one_stream_binds_one_role_once_at_a_time`. Here, the old test's third
/// case: the same stream in one role twice with two contexts, always.
#[test]
fn a_stream_cannot_feed_one_role_twice_with_two_contexts() {
    let mut plan = tanks();
    let a = id("tank_mean", "tank_a");
    plan.bindings
        .insert(Binding::new(a, "temperature", "urn:probe_1").with_context("unit=K"));
    assert!(matches!(
        refused(&plan),
        Invalid::OverlappingBindings { .. }
    ));
}

/// `operator_versions_name_definitions_not_inputs`.
#[test]
fn new_bindings_rebind_and_a_new_definition_redefines() {
    let active = tanks();
    let a = id("tank_mean", "tank_a");
    let mut rebound = active.clone();
    rebound
        .bindings
        .insert(Binding::new(a.clone(), "temperature", "urn:probe_9"));
    let c = compare(&active, &rebound);
    assert_eq!(c.instances[&a], Class::Rebound);
    assert_eq!(c.instances[&id("tank_mean", "tank_b")], Class::Unchanged);

    let mut redefined = active.clone();
    redefined.templates.get_mut("tank_mean").unwrap().window =
        Window::buckets(0, 5 * MINUTE).unwrap();
    let c = compare(&active, &redefined);
    assert!(c.instances.values().all(|c| *c == Class::Redefined));
    assert_eq!(
        (c.ended.len(), c.added.len()),
        (1, 1),
        "only the template row"
    );
}

/// `operator_parameters_are_part_of_its_immutable_definition`.
#[test]
fn a_changed_parameter_redefines_only_its_instance() {
    let active = tanks();
    let a = id("tank_mean", "tank_a");
    let mut changed = active.clone();
    changed
        .instances
        .get_mut(&a)
        .unwrap()
        .parameters
        .insert("offset".into(), json!(0.5));
    let c = compare(&active, &changed);
    assert_eq!(c.instances[&a], Class::Redefined);
    assert_eq!(c.instances[&id("tank_mean", "tank_b")], Class::Unchanged);
    assert_ne!(active.digest(&a), changed.digest(&a));
}

/// `roles_name_input_sets_and_a_stream_may_take_two_roles`.
#[test]
fn a_stream_may_feed_two_roles_and_one_binding_listed_twice_is_one_row() {
    let mut plan = tanks();
    let roles = &mut plan.templates.get_mut("tank_mean").unwrap().roles;
    roles.insert("reference".into(), RoleSpec::latest(None));
    let a = id("tank_mean", "tank_a");
    plan.bindings
        .insert(Binding::new(a.clone(), "reference", "urn:probe_1"));
    let before = plan.bindings.len();
    plan.bindings
        .insert(Binding::new(a.clone(), "reference", "urn:probe_1"));
    assert_eq!(plan.bindings.len(), before);
    plan.validate().unwrap();
    assert_eq!(
        plan.bindings_of(&a)
            .filter(|b| b.stream == "urn:probe_1")
            .count(),
        2
    );
}

/// `plan_rebuild_clears_old_geometry_and_removed_outputs`.
#[test]
fn an_instance_left_out_is_removed() {
    let active = tanks();
    let mut fewer = active.clone();
    let b = id("tank_mean", "tank_b");
    fewer.instances.remove(&b);
    fewer.bindings.retain(|x| x.instance != b);
    let c = compare(&active, &fewer);
    assert_eq!(c.instances[&b], Class::Removed);
    assert_eq!((c.ended.instances.len(), c.ended.bindings.len()), (1, 1));
    assert!(c.added.is_empty());
}

/// `operator_without_inputs_can_gain_them_at_next_plan_boundary`.
#[test]
fn an_instance_without_bindings_is_valid_and_gaining_them_rebinds_it() {
    let mut bare = tanks();
    bare.bindings.clear();
    bare.validate().unwrap();
    let c = compare(&bare, &tanks());
    assert!(c.instances.values().all(|c| *c == Class::Rebound));
}

/// `plans_reject_sequential_functions_they_cannot_order`: see
/// `a_running_total_reads_its_own_output_and_cannot_be_vectorized`.
#[test]
fn a_vectorized_function_may_read_other_instances() {
    let mut plan = tanks();
    plan.templates.get_mut("tank_mean").unwrap().function.mode = Mode::Vectorized;
    plan.validate().unwrap();
}

// Comparison beyond the old tests.

#[test]
fn annotations_and_freshness_change_rows_but_not_classes() {
    let active = tanks();
    let mut noted = active.clone();
    let t = noted.templates.get_mut("tank_mean").unwrap();
    t.annotations = json!({"app": "tank-health", "version": 3});
    t.freshness = Freshness::Asynchronous;
    noted
        .instances
        .get_mut(&id("tank_mean", "tank_a"))
        .unwrap()
        .annotations = json!({"group": "north"});
    let c = compare(&active, &noted);
    assert!(c.instances.values().all(|c| *c == Class::Unchanged));
    assert_eq!((c.ended.len(), c.added.len()), (2, 2));
}

#[test]
fn activating_the_same_plan_changes_no_row() {
    let c = compare(&tanks(), &tanks());
    assert!(c.is_empty());
    assert!(c.instances.values().all(|c| *c == Class::Unchanged));
}
