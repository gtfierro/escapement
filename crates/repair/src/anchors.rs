//! Sets of anchors, kept as interval sets in anchor time: a set holds the
//! anchors of the window shape that lie in it.

use escapement_geometry::{Anchors, Interval, IntervalSet, Role, Time, Window};

/// The anchors whose `role` reads a time in `set`.
pub fn readers(window: &Window, role: &Role, set: &IntervalSet) -> IntervalSet {
    set.iter()
        .map(|i| window.readers(role, *i))
        .filter(|i| !i.is_empty())
        .collect()
}

/// The anchors of a grid in `set`, in order. `set` must be bounded where it
/// holds anchors. `None` for instant anchors, which are found from data.
pub fn grid(window: &Window, set: &IntervalSet) -> Option<Vec<Time>> {
    if matches!(window.anchors(), Anchors::Instant) {
        return None;
    }
    let mut anchors = Vec::new();
    for interval in set.iter() {
        anchors.extend(window.anchors_in(*interval).expect("a grid").iter());
    }
    Some(anchors)
}

/// The times the bodies of the anchors in `set` own.
pub fn bodies(window: &Window, set: &IntervalSet) -> IntervalSet {
    match window.anchors() {
        Anchors::Instant => set.clone(),
        Anchors::Grid { .. } => set
            .iter()
            .filter_map(|i| {
                let range = window.anchors_in(*i).expect("a grid");
                let (first, last) = (range.first()?, range.last()?);
                Some(Interval::new(first, window.body(last).end))
            })
            .collect(),
    }
}

/// `set` as points.
pub fn points(times: impl IntoIterator<Item = Time>) -> IntervalSet {
    times.into_iter().map(Interval::point).collect()
}
