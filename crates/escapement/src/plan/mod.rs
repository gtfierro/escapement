//! Plans for the Escapement engine.
//!
//! A plan is the complete description of what the engine computes, in three
//! relations:
//!
//! - a [`Template`] is one calculation: its function, window, roles and
//!   ports;
//! - an [`Instance`] applies a template to one group, with parameters, and
//!   owns one stream per port;
//! - a [`Binding`] feeds a stream to an instance in a role, over a span of
//!   event time.
//!
//! This module checks plans ([`Plan::validate`]), orders their instances
//! ([`Dag`]), digests each instance's definition ([`Plan::digest`]),
//! compares a new plan with the active one ([`compare`]), and turns plans
//! into the rows of the plan tables and back ([`Plan::rows`],
//! [`Plan::from_rows`]). An [`Active`] holds a plan that no longer changes
//! and keeps its digests, rows and graph once worked out. The module does
//! no I/O, and names streams rather than numbering them.

mod active;
mod compare;
mod json;
mod model;
mod rows;
mod validate;

pub use active::{Active, Groups, compare_active};
pub use compare::{Class, Comparison, Reason, compare};
pub use json::{Canonical, DecodeError};
pub use model::{Binding, Function, Instance, InstanceId, Plan, Reads, RoleSpec, Template};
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
    hex(&Sha256::digest(bytes))
}

/// `bytes` in lowercase hexadecimal.
pub(crate) fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
