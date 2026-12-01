//! The laws every later crate relies on, checked on random shapes.

use escapement::geometry::{Interval, IntervalSet, Reach, Role, Source, Window};
use proptest::prelude::*;
use std::collections::BTreeSet;

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 5000,
        // A failure prints its smallest case; there is no source file beside
        // an integration test to record it in.
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

/// Windows with small parameters, so that random times land near each other.
fn small_window() -> impl Strategy<Value = Window> {
    prop_oneof![
        Just(Window::instant()),
        (-100i64..100, 1i64..40).prop_map(|(o, s)| Window::grid_points(o, s).unwrap()),
        (-100i64..100, 1i64..40).prop_map(|(o, s)| Window::buckets(o, s).unwrap()),
    ]
}

/// Valid roles with small reach.
fn small_role() -> impl Strategy<Value = Role> {
    prop_oneof![
        (0i64..30, 0i64..30, any::<bool>()).prop_map(|(b, a, d)| Role::span(b, a).driving(d)),
        (1i64..30).prop_map(|b| Role::span(b, 0).own_ports()),
        (prop::option::of(1i64..30), any::<bool>()).prop_map(|(m, d)| Role::latest(m).driving(d)),
        prop::option::of(1i64..30).prop_map(|m| Role::latest(m).own_ports()),
    ]
}

/// Any value, with the extremes and their neighbours made likely.
fn wide() -> impl Strategy<Value = i64> {
    prop_oneof![
        any::<i64>(),
        Just(i64::MIN),
        Just(i64::MIN + 1),
        Just(i64::MAX),
        Just(i64::MAX - 1),
        Just(0i64),
        (i64::MAX - 1000)..=i64::MAX,
        i64::MIN..(i64::MIN + 1000),
    ]
}

/// A valid time: neither unbounded end.
fn valid_time() -> impl Strategy<Value = i64> {
    wide().prop_map(|t| t.clamp(i64::MIN + 1, i64::MAX - 1))
}

fn wide_positive() -> impl Strategy<Value = i64> {
    wide().prop_map(|x| x.checked_abs().unwrap_or(i64::MAX).max(1))
}

fn wide_window() -> impl Strategy<Value = Window> {
    prop_oneof![
        Just(Window::instant()),
        (wide(), wide_positive()).prop_map(|(o, s)| Window::grid_points(o, s).unwrap()),
        (wide(), wide_positive()).prop_map(|(o, s)| Window::buckets(o, s).unwrap()),
    ]
}

fn wide_role() -> impl Strategy<Value = Role> {
    let non_negative = || wide().prop_map(|x| x.checked_abs().unwrap_or(i64::MAX));
    prop_oneof![
        (non_negative(), non_negative()).prop_map(|(b, a)| Role::span(b, a)),
        wide_positive().prop_map(|b| Role::span(b, 0).own_ports()),
        prop::option::of(wide_positive()).prop_map(Role::latest),
        prop::option::of(wide_positive()).prop_map(|m| Role::latest(m).own_ports()),
    ]
}

fn reads_holds(w: &Window, role: &Role, t: i64, s: i64) -> bool {
    w.reads(role, t).contains(s)
}

fn readers_holds(w: &Window, role: &Role, t: i64, s: i64) -> bool {
    w.readers(role, Interval::point(s)).contains(t)
}

proptest! {
    #![proptest_config(config())]

    /// Sound and exact: s is in reads(role, t) exactly when t is in
    /// readers(role, [s, s + 1)).
    #[test]
    fn readers_inverts_reads(w in small_window(), role in small_role(),
                             t in -300i64..300, offset in -80i64..80) {
        let s = t + offset;
        prop_assert_eq!(reads_holds(&w, &role, t, s), readers_holds(&w, &role, t, s),
            "t={} s={} reads={:?} readers={:?}", t, s, w.reads(&role, t),
            w.readers(&role, Interval::point(s)));
    }

    /// The same, for any parameters and any valid times.
    #[test]
    fn readers_inverts_reads_at_the_bounds(w in wide_window(), role in wide_role(),
                                           t in valid_time(), s in valid_time()) {
        prop_assert_eq!(reads_holds(&w, &role, t, s), readers_holds(&w, &role, t, s));
    }

    /// readers of an interval is the union of readers of its points.
    #[test]
    fn readers_is_additive(w in small_window(), role in small_role(),
                           a in -300i64..300, len in 0i64..40) {
        let whole = IntervalSet::from(w.readers(&role, Interval::new(a, a + len)));
        let parts: IntervalSet = (a..a + len)
            .map(|s| w.readers(&role, Interval::point(s)))
            .collect();
        prop_assert_eq!(whole, parts);
    }

    /// On a bucket grid every time has one owner, an anchor whose body holds
    /// it, and bodies of neighbouring anchors do not hold it.
    #[test]
    fn buckets_partition_time(origin in -100i64..100, step in 1i64..40, s in -500i64..500) {
        let w = Window::buckets(origin, step).unwrap();
        let o = w.owner(s).unwrap();
        prop_assert!(w.anchors_in(Interval::point(o)).unwrap().contains(o));
        prop_assert!(w.body(o).contains(s));
        prop_assert!(!w.body(o - step).contains(s));
        prop_assert!(!w.body(o + step).contains(s));
    }

    /// On a grid of points a time has an owner exactly when it is an anchor.
    #[test]
    fn grid_points_own_themselves(origin in -100i64..100, step in 1i64..40, s in -500i64..500) {
        let w = Window::grid_points(origin, step).unwrap();
        let is_anchor = (s - origin).rem_euclid(step) == 0;
        prop_assert_eq!(w.owner(s), is_anchor.then_some(s));
    }

    /// Ownership at the bounds: an owner, when there is one, is an anchor
    /// whose body holds the time.
    #[test]
    fn ownership_at_the_bounds(origin in wide(), step in wide_positive(), s in valid_time()) {
        let w = Window::buckets(origin, step).unwrap();
        let exact = origin as i128 + (s as i128 - origin as i128).div_euclid(step as i128) * step as i128;
        match w.owner(s) {
            Some(o) => {
                prop_assert_eq!(o as i128, exact);
                prop_assert!(w.body(o).contains(s));
            }
            None => prop_assert!(exact < i64::MIN as i128),
        }
    }

    /// A role on the template's own ports reads only output from before t.
    #[test]
    fn own_output_is_earlier(w in wide_window(), role in wide_role(), t in valid_time()) {
        if role.source == Source::OwnPorts {
            prop_assert!(w.reads(&role, t).end <= t);
            prop_assert!(!w.readers(&role, Interval::point(t)).contains(t));
        }
    }

    /// anchors_in agrees with listing every anchor by brute force.
    #[test]
    fn anchors_in_matches_brute_force(origin in -100i64..100, step in 1i64..40,
                                      a in -500i64..500, len in 0i64..300, bucket in any::<bool>()) {
        let w = if bucket { Window::buckets(origin, step) } else { Window::grid_points(origin, step) }.unwrap();
        let listed: Vec<i64> = w.anchors_in(Interval::new(a, a + len)).unwrap().iter().collect();
        let brute: Vec<i64> = (a..a + len).filter(|t| (t - origin).rem_euclid(step) == 0).collect();
        prop_assert_eq!(listed, brute);
    }

    /// No function panics, whatever the parameters.
    #[test]
    fn no_panic_at_the_bounds(w in wide_window(), role in wide_role(), t in wide(), u in wide()) {
        let _ = w.validate(&[role]);
        let _ = w.body(t);
        let _ = w.reads(&role, t);
        let i = Interval::new(t.min(u), t.max(u));
        let _ = w.readers(&role, i);
        if let Some(r) = w.anchors_in(i) {
            let _ = (r.first(), r.last(), r.len(), r.contains(t));
            let _ = r.iter().take(3).count();
        }
        let _ = w.owner(t);
        let _ = Interval::point(t);
    }

    /// Validation accepts exactly the roles the design allows.
    #[test]
    fn validation_rules(w in small_window(), role in small_role()) {
        let driving_span = Role::span(0, 0);
        let result = w.validate(&[driving_span, role]);
        let grid = !matches!(w.anchors(), escapement::geometry::Anchors::Instant);
        let refused = match role.reach {
            Reach::Latest { max_age } => role.driving && max_age.is_none() && grid,
            Reach::Span { .. } => false,
        };
        prop_assert_eq!(result.is_err(), refused);
    }
}

fn invariant(s: &IntervalSet) -> bool {
    s.iter().all(|i| !i.is_empty()) && s.intervals().windows(2).all(|w| w[0].end < w[1].start)
}

fn times(s: &IntervalSet) -> BTreeSet<i64> {
    s.iter().flat_map(|i| i.start..i.end).collect()
}

fn small_set() -> impl Strategy<Value = Vec<(i64, i64)>> {
    prop::collection::vec((0i64..64, 0i64..12), 0..6)
}

fn build(pairs: &[(i64, i64)]) -> (IntervalSet, BTreeSet<i64>) {
    let set: IntervalSet = pairs
        .iter()
        .map(|&(a, l)| Interval::new(a, a + l))
        .collect();
    let model = pairs.iter().flat_map(|&(a, l)| a..a + l).collect();
    (set, model)
}

#[derive(Debug, Clone)]
enum SetOp {
    Insert(i64, i64),
    Union(Vec<(i64, i64)>),
    Intersect(Vec<(i64, i64)>),
    Subtract(Vec<(i64, i64)>),
}

fn set_op() -> impl Strategy<Value = SetOp> {
    prop_oneof![
        (0i64..64, 0i64..12).prop_map(|(a, l)| SetOp::Insert(a, a + l)),
        small_set().prop_map(SetOp::Union),
        small_set().prop_map(SetOp::Intersect),
        small_set().prop_map(SetOp::Subtract),
    ]
}

proptest! {
    #![proptest_config(config())]

    /// Every operation keeps the set sorted, disjoint and not touching, and
    /// agrees with a plain set of integers.
    #[test]
    fn interval_sets_agree_with_integer_sets(start in small_set(), ops in prop::collection::vec(set_op(), 0..8)) {
        let (mut set, mut model) = build(&start);
        prop_assert!(invariant(&set));
        prop_assert_eq!(times(&set), model.clone());
        for op in ops {
            match op {
                SetOp::Insert(a, b) => {
                    set.insert(Interval::new(a, b));
                    model.extend(a..b);
                }
                SetOp::Union(pairs) => {
                    let (other, m) = build(&pairs);
                    set = set.union(&other);
                    model = model.union(&m).copied().collect();
                }
                SetOp::Intersect(pairs) => {
                    let (other, m) = build(&pairs);
                    set = set.intersect(&other);
                    model = model.intersection(&m).copied().collect();
                }
                SetOp::Subtract(pairs) => {
                    let (other, m) = build(&pairs);
                    set = set.subtract(&other);
                    model = model.difference(&m).copied().collect();
                }
            }
            prop_assert!(invariant(&set), "{:?}", set);
            prop_assert_eq!(times(&set), model.clone());
            for t in -2..80 {
                prop_assert_eq!(set.contains(t), model.contains(&t));
                prop_assert_eq!(set.meets(&Interval::new(t, t + 3)),
                    (t..t + 3).any(|u| model.contains(&u)));
            }
        }
    }

    /// coalesce keeps every time, and leaves at most max intervals.
    #[test]
    fn coalesce_covers_and_bounds(pairs in prop::collection::vec((0i64..200, 0i64..5), 0..30), max in 0usize..10) {
        let (set, model) = build(&pairs);
        let c = set.coalesce(max);
        prop_assert!(invariant(&c));
        prop_assert!(c.len() <= max.max(1));
        prop_assert!(times(&c).is_superset(&model));
        prop_assert_eq!(c.hull(), set.hull());
        if set.len() <= max {
            prop_assert_eq!(c, set);
        }
    }
}
