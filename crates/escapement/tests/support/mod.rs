//! Test-only oracles, random generators, and the store contract suite, kept
//! out of the `escapement` library crate.

#![allow(dead_code)]

pub mod contract;
pub mod exec;
#[path = "../../src/bin/fixture.rs"]
pub mod fixture;
pub mod memory;
pub mod plan;
pub mod repair;

pub use memory::MemoryStore;
