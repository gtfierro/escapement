//! The DuckDB store against the contract.

use escapement_series::Store;
use escapement_series::contract::Fixture;
use escapement_store::{DuckStore, Options};

struct Duck {
    store: Option<DuckStore>,
    path: std::path::PathBuf,
    _dir: tempfile::TempDir,
}

impl Fixture for Duck {
    fn store(&self) -> &dyn Store {
        self.store.as_ref().expect("open")
    }

    fn reopen(&mut self) -> bool {
        self.store = None;
        self.store = Some(DuckStore::open(&self.path, &Options::default()).expect("reopen"));
        true
    }
}

fn fresh() -> Option<Box<dyn Fixture>> {
    let dir = tempfile::tempdir().expect("temporary directory");
    let path = dir.path().join("store.duckdb");
    let store = DuckStore::open(&path, &Options::default()).expect("open");
    Some(Box::new(Duck {
        store: Some(store),
        path,
        _dir: dir,
    }))
}

escapement_series::store_contract!(fresh);
