//! Plans for the Escapement engine.
//!
//! A plan is the complete description of what the engine computes, in three
//! relations:
//!
//! - a [`Template`] is one calculation: its function, window, roles, ports
//!   and freshness;
//! - an [`Instance`] applies a template to one group, with parameters, and
//!   owns one stream per port;
//! - a [`Binding`] feeds a stream to an instance in a role, over a span of
//!   event time.
//!
//! This crate checks plans ([`Plan::validate`]), orders their instances
//! ([`Dag`]), digests each instance's definition ([`Plan::digest`]),
//! compares a new plan with the active one ([`compare`]), and turns plans
//! into the rows of the plan tables and back ([`Plan::rows`],
//! [`Plan::from_rows`]). It does no I/O, and names streams rather than
//! numbering them.
//!
//! The design is `docs/plans/data-processing-model.md` in the Acquirium
//! repository, section "Plans".

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod compare;
mod json;
mod model;
mod rows;
#[cfg(feature = "testing")]
pub mod testing;
mod validate;

pub use compare::{Class, Comparison, compare};
pub use escapement_geometry::{
    Anchors, Body, Interval, IntervalSet, Reach, Role, ShapeError, Source, Time, UNBOUNDED_END,
    UNBOUNDED_START, Window,
};
pub use json::{Canonical, DecodeError};
pub use model::{
    Binding, Freshness, Function, Instance, InstanceId, Mode, Plan, Reads, RoleSpec, Template,
};
pub use rows::{BindingRow, InstanceRow, Rows, TemplateRow};
pub use validate::{Dag, Invalid};

/// A JSON value.
pub type Json = serde_json::Value;

/// A JSON object.
pub type Object = serde_json::Map<String, Json>;

/// The lowercase hex SHA-256 of `bytes`, the form of every digest:
/// definitions, contexts, module files and requests.
pub fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut out = String::with_capacity(digest.len() * 2);
    for b in digest {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
