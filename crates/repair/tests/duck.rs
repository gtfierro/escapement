//! The function and maintenance laws on the DuckDB store.

use escapement_repair::testing::{
    check_maintenance, failing_steps, functions, prepared_plans, recompute, run_history, steps,
    stored,
};
use escapement_repair::{Settings, Status};
use escapement_store::{DuckStore, Options};
use proptest::prelude::*;

/// A store in a temporary directory, removed with it.
fn open() -> (tempfile::TempDir, DuckStore) {
    let dir = tempfile::tempdir().expect("temporary directory");
    let store =
        DuckStore::open(&dir.path().join("store.duckdb"), &Options::default()).expect("open");
    (dir, store)
}

fn config() -> ProptestConfig {
    ProptestConfig {
        cases: 40,
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

fn settings() -> Settings {
    Settings {
        threads: 2,
        ..Settings::default()
    }
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn the_function_law(plan in prepared_plans(), steps in steps(5)) {
        let (_dir, store) = open();
        run_history(&store, &functions(), &settings(), plan, &steps, false, |plan, n, built| {
            for (id, r) in &built.report.instances {
                prop_assert_ne!(r.status, Status::Failed, "{} failed", id);
            }
            let expected = recompute(&store, &functions(), plan, n).expect("the oracle");
            for (stream, series) in expected {
                prop_assert_eq!(stored(&store, n, &stream), series, "{} at {}", stream, n);
            }
            Ok(())
        })?;
    }

    #[test]
    fn the_maintenance_law(plan in prepared_plans(), steps in failing_steps(6)) {
        let (_dir, store) = open();
        let functions = functions();
        run_history(&store, &functions, &settings(), plan, &steps, false, |_, n, _| {
            check_maintenance(&store, &functions, n).map_err(TestCaseError::fail)
        })?;
    }
}
