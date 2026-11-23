//! The engine on two Python pools that read no module files: an
//! activation brings its module's bytes, which the store keeps, and the
//! pools run those bytes, after the file changes and after the engine
//! opens again.
//!
//! These tests need the environment `uv sync` builds, or an interpreter
//! named by `ESCAPEMENT_PYTHON`, with polars and pyarrow.

mod common;

use common::{Backend, Model, current, module, outputs, request, runner, settings, sources_at};
use escapement_engine::{Engine, Executors, RequestId};
use escapement_exec::testing::write_python_functions;
use escapement_plan::Plan;
use escapement_plan::testing::plans;
use escapement_repair::testing::{prepare, writes};
use escapement_series::Store;
use proptest::strategy::{Strategy, ValueTree};
use std::sync::Arc;
use std::time::Duration;

fn pools(store: Arc<dyn Store>, directory: &std::path::Path) -> Executors {
    let python = escapement_exec::testing::python();
    assert!(
        python.is_file(),
        "no Python at {}: run `uv sync`, or set ESCAPEMENT_PYTHON",
        python.display()
    );
    let pool = |workers| {
        let mut s = escapement_exec::Settings::new(&python);
        // Its parent package is imported from the path; the module itself
        // only from the bytes the engine holds.
        s.path = vec![directory.to_owned()];
        s.workers = workers;
        s
    };
    Executors::python(store, pool(2), pool(1)).unwrap()
}

#[test]
fn the_pools_run_the_bytes_the_store_keeps() {
    let directory = tempfile::tempdir().unwrap();
    let file = write_python_functions(directory.path()).unwrap();
    let module = module(&std::fs::read(&file).unwrap(), &file.display().to_string());
    let digest = module.digest.clone();
    let mut runner = runner(1);
    let plan: Plan = loop {
        let mut plan = prepare(plans().new_tree(&mut runner).unwrap().current());
        if plan.instances.len() >= 3 && plan.bindings.len() >= 5 {
            for t in plan.templates.values_mut() {
                t.function.digest = digest.clone();
            }
            break plan;
        }
    };
    let batches: Vec<_> = (0..6)
        .map(|_| writes(40).new_tree(&mut runner).unwrap().current())
        .collect();

    let mut backend = Backend::duckdb();
    let open = |backend: &Backend| {
        let executors = pools(backend.store(), directory.path());
        Engine::open(backend.store(), executors, settings(false)).unwrap()
    };
    let engine = open(&backend);
    engine
        .activate(RequestId::new("test", "plan"), plan.clone(), vec![module])
        .unwrap();
    // The file changes; the engine runs what it was given.
    std::fs::write(&file, "raise ImportError('read from the file')\n").unwrap();
    let mut model = Model::default();
    let send = |model: &mut Model, engine: &Engine, from: usize, to: usize| {
        let mut last = None;
        for (n, w) in batches.iter().enumerate().take(to).skip(from) {
            let r = request(w);
            model.apply(&r);
            last = Some(common::write(engine, RequestId::new("test", n.to_string()), r).unwrap());
        }
        engine
            .snapshot_after(last.unwrap(), Duration::from_secs(120))
            .unwrap();
    };
    let check = |model: &Model, engine: &Engine, backend: &Backend| {
        let store = backend.store();
        let n = engine.status().published;
        let mut model = model.clone();
        model.0.retain(|_, s| !s.is_empty());
        assert_eq!(sources_at(&*store, n), model);
        current(&*store, n).unwrap();
        let computed: usize = outputs(&*store, &plan, n).values().map(|s| s.len()).sum();
        assert!(
            computed >= 10,
            "only {computed} derived readings: Python barely ran"
        );
    };
    send(&mut model, &engine, 0, 3);
    check(&model, &engine, &backend);
    engine.close(true).unwrap();
    backend.reopen();
    let engine = open(&backend);
    send(&mut model, &engine, 3, 6);
    check(&model, &engine, &backend);
    engine.close(true).unwrap();
}
