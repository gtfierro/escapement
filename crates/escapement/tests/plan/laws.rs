//! The laws of plans, checked on random valid plans and edits of them.

use crate::support::plan::{apply, edits, plan_and_edit, plans};
use escapement::geometry::{Interval, Window};
use escapement::plan::{
    Active, Binding, Canonical, Class, Freshness, InstanceId, Invalid, Json, Plan, RoleSpec,
    compare,
};
use proptest::prelude::*;
use std::collections::{BTreeMap, BTreeSet};

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 2000,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

/// Times near every span end the generator makes, and the far ends.
fn sample_times(p: &Plan, q: &Plan) -> BTreeSet<i64> {
    let mut times: BTreeSet<i64> = (-200..200).step_by(7).collect();
    times.extend([i64::MIN + 1, i64::MAX - 1]);
    for b in p.bindings.iter().chain(&q.bindings) {
        for t in [b.span.start, b.span.end] {
            times.extend([t.saturating_sub(1), t, t.saturating_add(1)]);
        }
    }
    times.retain(|t| *t != i64::MIN && *t != i64::MAX);
    times
}

fn bindings(p: &Plan, id: &InstanceId) -> BTreeSet<Binding> {
    p.bindings_of(id).cloned().collect()
}

/// Every canonical value of the rows.
fn canonicals(p: &Plan) -> Vec<Canonical> {
    let rows = p.rows();
    let mut out = Vec::new();
    for t in &rows.templates {
        out.extend([t.definition.clone(), t.annotations.clone()]);
    }
    for i in &rows.instances {
        out.extend([i.parameters.clone(), i.annotations.clone()]);
    }
    out
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn generated_and_edited_plans_are_valid((p, q) in plan_and_edit()) {
        p.validate().map_err(|e| TestCaseError::fail(format!("{e}")))?;
        q.validate().map_err(|e| TestCaseError::fail(format!("{e}")))?;
    }

    #[test]
    fn rows_round_trip(p in plans()) {
        prop_assert_eq!(Plan::from_rows(&p.rows()).unwrap(), p.clone());
        for c in canonicals(&p) {
            // However a database writes the text back, it reads as the same.
            let pretty = serde_json::to_string_pretty(&c.value()).unwrap();
            prop_assert_eq!(Canonical::parse(&pretty).unwrap(), c.clone());
            prop_assert_eq!(Canonical::parse(c.as_str()).unwrap(), c);
        }
    }

    #[test]
    fn digests_ignore_bindings_annotations_and_freshness(p in plans()) {
        let mut other = p.clone();
        other.bindings.clear();
        for t in other.templates.values_mut() {
            t.annotations = Json::from("changed");
            t.freshness = match t.freshness {
                Freshness::Synchronous => Freshness::Asynchronous,
                Freshness::Asynchronous => Freshness::Synchronous,
            };
        }
        for i in other.instances.values_mut() {
            i.annotations = Json::from("changed");
            // The same parameters, inserted in the other order.
            i.parameters = i.parameters.clone().into_iter().rev().collect();
        }
        for id in p.instances.keys() {
            prop_assert_eq!(p.digest(id), other.digest(id));
        }
    }

    #[test]
    fn digests_change_with_every_definitional_field(p in plans()) {
        type Change = fn(&mut Plan, &InstanceId);
        let changes: [(&str, Change); 9] = [
            ("parameter", |p, id| {
                p.instances.get_mut(id).unwrap().parameters.insert("zz".into(), Json::Null);
            }),
            ("output", |p, id| {
                let outputs = &mut p.instances.get_mut(id).unwrap().outputs;
                outputs.values_mut().next().unwrap().push('\'');
            }),
            ("module", |p, id| p.templates.get_mut(&id.template).unwrap().function.module.push('\'')),
            ("name", |p, id| p.templates.get_mut(&id.template).unwrap().function.name.push('\'')),
            ("digest", |p, id| p.templates.get_mut(&id.template).unwrap().function.digest.push('\'')),
            ("window", |p, id| {
                let t = p.templates.get_mut(&id.template).unwrap();
                t.window = if t.window == Window::instant() {
                    Window::grid_points(0, 1).unwrap()
                } else {
                    Window::instant()
                };
            }),
            ("role added", |p, id| {
                let t = p.templates.get_mut(&id.template).unwrap();
                t.roles.insert("zz".into(), RoleSpec::latest(None));
            }),
            ("role changed", |p, id| {
                let t = p.templates.get_mut(&id.template).unwrap();
                let role = t.roles.values_mut().next().unwrap();
                role.driving = !role.driving;
            }),
            ("port", |p, id| {
                p.templates.get_mut(&id.template).unwrap().ports.insert("zz".into());
            }),
        ];
        for id in p.instances.keys() {
            for (what, change) in &changes {
                let mut q = p.clone();
                change(&mut q, id);
                prop_assert_ne!(p.digest(id), q.digest(id), "{}", what);
            }
        }
    }

    #[test]
    fn a_plan_compared_with_itself_is_unchanged(p in plans()) {
        let c = compare(&p, &p);
        prop_assert!(c.is_empty());
        prop_assert!(c.instances.values().all(|c| *c == Class::Unchanged));
        prop_assert_eq!(c.instances.len(), p.instances.len());
    }

    #[test]
    fn classes_follow_their_definitions((p, q) in plan_and_edit()) {
        let c = compare(&p, &q);
        let ids: BTreeSet<&InstanceId> = p.instances.keys().chain(q.instances.keys()).collect();
        prop_assert_eq!(c.instances.len(), ids.len());
        for id in ids {
            let expected = match (p.instances.contains_key(id), q.instances.contains_key(id)) {
                (false, _) => Class::New,
                (_, false) => Class::Removed,
                _ if p.digest(id) != q.digest(id) => Class::Redefined,
                _ if bindings(&p, id) != bindings(&q, id) => Class::Rebound,
                _ => Class::Unchanged,
            };
            prop_assert_eq!(c.instances[id], expected, "{}", id);
        }
    }

    #[test]
    fn ended_and_added_rows_turn_one_plan_into_the_other((p, q) in plan_and_edit()) {
        let c = compare(&p, &q);
        let (before, after) = (p.rows(), q.rows());
        prop_assert_eq!(before.apply(&c.ended, &c.added), after.clone());
        prop_assert!(c.added.is_disjoint(&before));
        prop_assert!(c.ended.is_disjoint(&after));
        prop_assert!(c.ended.difference(&before).is_empty());
    }

    #[test]
    fn rebound_spans_are_exactly_where_bindings_differ((p, q) in plan_and_edit()) {
        let c = compare(&p, &q);
        let times = sample_times(&p, &q);
        for id in p.instances.keys().filter(|id| q.instances.contains_key(*id)) {
            let spans = c.rebound_spans(id);
            let roles: BTreeSet<&String> = p.templates[&id.template].roles.keys()
                .chain(q.templates[&id.template].roles.keys()).collect();
            for &t in &times {
                let (before, after) = (p.bound_at(id, t), q.bound_at(id, t));
                for role in &roles {
                    let of = |s: &BTreeSet<(&str, &str, &str)>| -> BTreeSet<(String, String)> {
                        s.iter().filter(|b| b.0 == role.as_str())
                            .map(|b| (b.1.to_owned(), b.2.to_owned())).collect()
                    };
                    let differ = of(&before) != of(&after);
                    let inside = spans.get(*role).is_some_and(|s| s.contains(t));
                    prop_assert_eq!(differ, inside, "{} role {} at {}", id, role, t);
                }
            }
        }
    }

    #[test]
    fn instances_come_after_those_they_read((p, e) in (plans(), edits())) {
        let p = apply(&p, &e);
        let dag = p.validate().unwrap();
        prop_assert_eq!(dag.order().len(), p.instances.len());
        let position: BTreeMap<&InstanceId, usize> =
            dag.order().iter().enumerate().map(|(i, id)| (id, i)).collect();
        for b in &p.bindings {
            if let Some((owner, _)) = dag.owner(&b.stream) {
                prop_assert!(position[owner] < position[&b.instance], "{} reads {}", b.instance, owner);
                prop_assert!(dag.sources(&b.instance).contains(owner));
                prop_assert!(dag.readers(owner).contains(&b.instance));
            }
        }
    }

    #[test]
    fn a_binding_is_refused_for_a_cycle_exactly_when_it_makes_one(
        p in plans(),
        reader in any::<usize>(),
        role in any::<usize>(),
        output in any::<usize>(),
    ) {
        let outputs: Vec<(String, InstanceId)> =
            p.outputs().map(|(s, id, _)| (s.to_owned(), id.clone())).collect();
        prop_assume!(!outputs.is_empty());
        let ids: Vec<&InstanceId> = p.instances.keys().collect();
        let reader = ids[reader % ids.len()].clone();
        let roles = crate::support::plan::bound_roles(&p, &reader);
        let role = roles[role % roles.len()].clone();
        let (stream, owner) = outputs[output % outputs.len()].clone();
        let overlaps = p.bindings.iter().any(|b| b.instance == reader && b.role == role && b.stream == stream);
        let mut q = p.clone();
        q.bindings.insert(Binding::new(reader.clone(), role, stream).during(Interval::ALL));

        // Brute force: does anything reach itself along owner -> reader?
        let owners: BTreeMap<&str, &InstanceId> = q.outputs().map(|(s, id, _)| (s, id)).collect();
        let mut edges: BTreeMap<&InstanceId, BTreeSet<&InstanceId>> = BTreeMap::new();
        for b in &q.bindings {
            if let Some(owner) = owners.get(b.stream.as_str()) {
                edges.entry(*owner).or_default().insert(&b.instance);
            }
        }
        let reaches = |from: &InstanceId, to: &InstanceId| {
            let mut seen = BTreeSet::new();
            let mut stack = vec![from];
            while let Some(x) = stack.pop() {
                for y in edges.get(x).into_iter().flatten() {
                    if *y == to { return true; }
                    if seen.insert(*y) { stack.push(*y); }
                }
            }
            false
        };
        let cyclic = reaches(&owner, &owner) || q.instances.keys().any(|i| reaches(i, i));

        match q.validate() {
            Err(Invalid::OverlappingBindings { .. }) => prop_assert!(overlaps),
            Err(Invalid::Cycle { instances }) => {
                prop_assert!(!overlaps && cyclic);
                // Each reads the one before it, and the first the last.
                for (i, id) in instances.iter().enumerate() {
                    let prev = &instances[(i + instances.len() - 1) % instances.len()];
                    prop_assert!(edges.get(prev).is_some_and(|r| r.contains(id)), "{} does not read {}", id, prev);
                }
            }
            Err(other) => prop_assert!(false, "refused for {}", other),
            Ok(_) => prop_assert!(!overlaps && !cyclic),
        }
    }

    /// Every instance is in exactly one group, of its own template; no
    /// instance reads another of its group; every group comes after the
    /// groups it reads from, and lists them as readers.
    #[test]
    fn groups_follow_the_graph(plan in plans()) {
        let active = Active::new(plan.clone());
        let dag = active.dag().expect("a valid plan");
        let groups = active.groups().expect("a valid plan");
        let all: Vec<&InstanceId> = groups.groups.iter().flatten().collect();
        prop_assert_eq!(all.len(), plan.instances.len());
        for (g, ids) in groups.groups.iter().enumerate() {
            prop_assert!(!ids.is_empty());
            for id in ids {
                prop_assert_eq!(groups.of[id], g);
                prop_assert_eq!(&id.template, &ids[0].template);
                for source in dag.sources(id) {
                    let s = groups.of[source];
                    prop_assert!(s < g, "{} reads {} of a later group", id, source);
                    prop_assert!(groups.readers[s].contains(&g));
                }
            }
        }
    }

    /// The index lists, under each stream, exactly the bindings of it.
    #[test]
    fn the_stream_index_lists_every_binding(plan in plans()) {
        let active = Active::new(plan.clone());
        let streams: BTreeSet<&str> = plan.bindings.iter().map(|b| b.stream.as_str()).collect();
        for stream in &streams {
            let want: Vec<&Binding> = plan.bindings.iter().filter(|b| b.stream == *stream).collect();
            let got: Vec<&Binding> = active.bound(stream).iter().collect();
            prop_assert_eq!(got, want);
        }
        prop_assert!(active.bound("no such stream").is_empty());
    }
}
