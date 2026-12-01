//! Test servers and fixtures shared by the store's tests.
//!
//! PostgreSQL: `ESCAPEMENT_TEST_POSTGRES` names a database, for example
//! `postgres://postgres@localhost:5432/escapement_test`; without it the tests
//! start a throwaway server with `postgresql_embedded`, whose binaries are
//! downloaded once into `~/.theseus`.
//!
//! TimescaleDB: `ESCAPEMENT_TEST_TIMESCALE` names a database with the
//! extension available. Without it the TimescaleDB tests print that they
//! were skipped.
//!
//! Each fixture uses a new schema, dropped when the fixture is.

#![allow(dead_code)]

#[cfg(feature = "postgres")]
mod pg;
// Not every test binary uses the PostgreSQL fixtures.
#[cfg(feature = "postgres")]
#[allow(unused_imports)]
pub use pg::*;

use escapement::series::batch::versions_rows;
use escapement::series::contract::Fixture;
use escapement::series::plan::{
    Binding, Freshness, Function, Instance, InstanceId, Json, Mode, Plan, RoleSpec, Template,
    Window,
};
use escapement::series::{Interval, Store, StreamId, StreamInfo, StreamKind, Version};
use escapement::store::{DuckStore, Options};

/// `n` source streams, `s0` onwards.
pub fn streams(n: u32) -> Vec<StreamInfo> {
    (0..n)
        .map(|i| StreamInfo {
            id: StreamId(i),
            name: format!("s{i}"),
            kind: StreamKind::Source,
        })
        .collect()
}

/// A plan with one template, `mean`, and an instance of it, `a`, that
/// reads `s0` and `s1` and outputs `derived:a`.
pub fn small_plan() -> Plan {
    let mut plan = Plan::default();
    plan.templates.insert(
        "mean".into(),
        Template {
            function: Function {
                module: "means.py".into(),
                name: "mean".into(),
                digest: "0".into(),
                mode: Mode::PerWindow,
            },
            window: Window::buckets(0, 10).unwrap(),
            roles: [("x".to_string(), RoleSpec::span(0, 0))].into(),
            ports: ["mean".to_string()].into(),
            freshness: Freshness::Synchronous,
            annotations: Json::Null,
        },
    );
    let a = InstanceId::new("mean", "a");
    plan.instances.insert(
        a.clone(),
        Instance {
            outputs: [("mean".to_string(), "derived:a".to_string())].into(),
            ..Instance::default()
        },
    );
    for s in ["s0", "s1"] {
        plan.bindings.insert(Binding::new(a.clone(), "x", s));
    }
    plan
}

/// Every version `store` holds through its published epoch.
pub fn all_versions(store: &dyn Store) -> Vec<Version> {
    let p = store.published().unwrap();
    versions_rows(&store.versions(p, None, Interval::ALL, None).unwrap()).unwrap()
}

/// TimescaleDB with chunks `chunk_interval` wide, compressed only when a
/// test asks.
pub fn timescale_options(chunk_interval: i64) -> Options {
    Options {
        chunk_interval,
        compress_after: None,
        ..Options::default()
    }
}

/// Opens a DuckDB store in a temporary directory.
pub struct Duck {
    pub store: Option<DuckStore>,
    pub path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

impl Duck {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().expect("temporary directory");
        let path = dir.path().join("store.duckdb");
        let store = DuckStore::open(&path, &Options::default()).expect("open");
        Self {
            store: Some(store),
            path,
            _dir: dir,
        }
    }

    pub fn duck(&self) -> &DuckStore {
        self.store.as_ref().expect("open")
    }
}

impl Fixture for Duck {
    fn store(&self) -> &dyn Store {
        self.duck()
    }

    fn reopen(&mut self) -> bool {
        self.store = None;
        self.store = Some(DuckStore::open(&self.path, &Options::default()).expect("reopen"));
        true
    }
}
