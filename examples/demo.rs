//! Run with `cargo run --example demo [fresh_database_path] [python_executable]`.
//! The fixture defines two room means, two alarms, and a building sum. Each call
//! to `step()` publishes one consistent snapshot of that whole dependency DAG.
mod support;
use softsensor_core::*;
use std::{path::PathBuf, sync::Arc, time::Duration};
use support::*;

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    // Without a path argument, the demo owns a temporary directory that is
    // removed on exit. Supplying a fresh path lets you inspect the database later.
    let directory = tempfile::tempdir()?;
    let path = args
        .first()
        .map(PathBuf::from)
        .unwrap_or_else(|| directory.path().join("demo.duckdb"));
    let python = args
        .get(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".venv/bin/python"));
    let open = || {
        // PythonExecutor invokes our Polars functions in Arrow worker processes.
        // The Rust core owns persistence and scheduling; workers only compute.
        Engine::open(
            &path,
            Limits::default(),
            Arc::new(PythonExecutor::new(&python)),
        )
    };
    let mut engine = open()?;
    if engine.snapshot()?.epoch != 0 {
        return Err("demo expects a fresh database".into());
    }
    let plan = plan(true);
    // Activation and readings enter the durable inbox. Acceptance does not make
    // them queryable yet. This plan uses real SPARQL-selected sensor memberships;
    // see support::plan for input/output declarations and the dependency graph.
    engine.submit("admin", "plan-1", Request::Activate { plan: plan.clone() })?;
    let initial = vec![
        put(A, 1, 20.0),
        put(A, 2, 24.0),
        put(B, 3, 30.0),
        put(C, 1, 100.0),
    ];
    let receipt = ingest(&engine, "initial", initial.clone());
    // Both queued requests fit in this epoch. The room means can run in parallel;
    // the building sum must wait for both. One transaction publishes all results.
    let report = engine.step()?.unwrap();
    // A's sample mean is (20+24)/2=22. Equal sensor weighting gives R=(22+30)/2=26.
    // S has only C=100, so the example building sum is 26+100=126. This sum is a
    // simple DAG/join demonstration, rather than a physical building temperature.
    // A zero-timeout read succeeds because step() already applied the receipt.
    assert_eq!(
        value(&engine.read_after(receipt, Duration::ZERO)?, R),
        Some(26.0)
    );
    assert_eq!(value(&engine.snapshot()?, TOTAL), Some(126.0));
    println!(
        "initial room=26 alarm=26 building=126; peak workers={}",
        report.peak_workers
    );
    // Retrying the SAME (source, request ID, payload) returns the original receipt
    // and schedules nothing. Reusing that identity with new content is an error.
    assert_eq!(ingest(&engine, "initial", initial), receipt);
    assert!(engine.step()?.is_none());
    // Same observation key, new value: B@10:03 is corrected from 30 to 20.
    // R becomes (22+20)/2=21. Its >25 alarm now returns an empty table, which
    // retracts the previously materialized alarm row in the same epoch.
    ingest(&engine, "correction", vec![put(B, 3, 20.0)]);
    engine.step()?;
    assert_eq!(value(&engine.snapshot()?, R), Some(21.0));
    assert_eq!(value(&engine.snapshot()?, RA), None);
    println!("correction room=21 alarm deleted");
    // Release the database owner and reopen the same file. Current source rows,
    // derived rows, active plan and applied frontier are all durable; there is no
    // authoritative worker state that needs to survive the restart.
    drop(engine);
    engine = open()?;
    assert_eq!(value(&engine.snapshot()?, R), Some(21.0));
    assert_eq!(value(&engine.snapshot()?, RA), None);
    println!("restart preserved the complete epoch");
    // Re-resolve the RDF graph after moving B from R to S, effective at 10:00.
    // Although no sensor reading changed, old history must be reinterpreted.
    // The plan ID changes; operator code versions and output stream IDs stay put.
    engine.submit(
        "admin",
        "plan-2",
        Request::Activate {
            plan: graph_without_b(plan),
        },
    )?;
    engine.step()?;
    assert_eq!(value(&engine.snapshot()?, R), Some(22.0));
    println!("graph repair room=22 (B now belongs to S)");
    // Late arrival and deletions use the same recompute-and-diff primitive:
    //  1. Add A@10:04=40 to an existing bucket: (20+24+40)/3 = 28; alarm reappears.
    //  2. Delete that observation: R returns to 22; alarm disappears.
    //  3. Delete A's remaining readings: R's group is empty; its mean is removed.
    // B is already in S, so it no longer contributes to any of these R results.
    for (id, mutations, expected) in [
        ("late", vec![put(A, 4, 40.0)], Some(28.0)),
        ("delete-late", vec![delete(A, 4)], Some(22.0)),
        ("delete-last", vec![delete(A, 1), delete(A, 2)], None),
    ] {
        let receipt = ingest(&engine, id, mutations);
        engine.step()?;
        assert_eq!(
            value(&engine.read_after(receipt, Duration::ZERO)?, R),
            expected
        );
        println!(
            "{id}: room={expected:?}, alarm={:?}",
            value(&engine.snapshot()?, RA)
        );
    }
    // Structural plan provenance and actual execution lineage were committed
    // alongside the values. A graph sink would write these records idempotently,
    // then call ack_provenance(); inspecting them does not acknowledge delivery.
    let outbox = engine.provenance(1000)?;
    assert!(!outbox.is_empty());
    println!(
        "{} durable provenance records; final epoch={}",
        outbox.len(),
        engine.snapshot()?.epoch
    );
    println!("All eight acceptance steps passed using RDF + Python/Polars + DuckDB.");
    Ok(())
}
