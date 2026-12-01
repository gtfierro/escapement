//! The checks on what a function returns, applied per instance.
//!
//! The reference executor applies them now; the Python pool will apply
//! them again to what a worker returns.
#![cfg_attr(not(feature = "testing"), allow(dead_code))]

use crate::exec::{Context, Value};
use crate::geometry::Time;
use std::collections::{BTreeMap, BTreeSet};

/// Refuses a result whose ports are not exactly the template's.
pub(crate) fn ports<'a>(
    context: &Context,
    got: impl IntoIterator<Item = &'a String>,
) -> Result<(), String> {
    let got: BTreeSet<&String> = got.into_iter().collect();
    let declared: BTreeSet<&String> = context.template().ports.iter().collect();
    if let Some(extra) = got.difference(&declared).next() {
        return Err(format!("returned port {extra:?}, which is not declared"));
    }
    if let Some(missing) = declared.difference(&got).next() {
        return Err(format!(
            "did not return port {missing:?}; return an empty frame to retract it"
        ));
    }
    Ok(())
}

/// Refuses an instance's output rows unless each lies on a declared port,
/// in the body of one of `evaluated`, with a finite number, and no port has
/// two rows at one time.
pub(crate) fn rows<'a>(
    context: &Context,
    evaluated: &BTreeSet<Time>,
    rows: impl IntoIterator<Item = (&'a str, Time, &'a Value)>,
) -> Result<(), String> {
    let window = &context.template().window;
    let mut seen: BTreeMap<&str, BTreeSet<Time>> = BTreeMap::new();
    for (port, time, value) in rows {
        if !context.template().ports.contains(port) {
            return Err(format!("returned port {port:?}, which is not declared"));
        }
        if !value.is_finite() {
            return Err(format!("port {port:?} at {time}: {value} is not finite"));
        }
        let owned = window
            .owner(time)
            .is_some_and(|t| evaluated.contains(&t) && window.body(t).contains(time));
        if !owned {
            return Err(format!(
                "port {port:?} at {time}: the time lies outside the body of every window evaluated"
            ));
        }
        if !seen.entry(port).or_default().insert(time) {
            return Err(format!("port {port:?} at {time}: two rows at one time"));
        }
    }
    Ok(())
}
