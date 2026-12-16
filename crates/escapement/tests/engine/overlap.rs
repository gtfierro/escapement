//! Recover a partially built plan after another output has already
//! published and processed a live correction in the same directory.

use super::epochs::gated;
use crate::common::fixture::{Builder, Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::{eventually, settings};
use crate::engine::layout10_crash::{Hook, crash_child, run_child};
use escapement::store::{DuckStore, Hooks, Options, StoragePolicy};
use escapement::{Engine, Error, Receipt};
use std::{fs, path::Path, sync::Arc, time::Duration};

const WAIT: Duration = Duration::from_secs(10);

/// Seal both inputs before starting the builds. Each live correction
/// must then overlay an immutable group until settlement can replace it.
fn options() -> Options {
    Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(0),
            settlement_rows: 2,
            ..Default::default()
        },
        hooks: Hooks::new(Arc::new(|| 100), Arc::new(|_| Ok(()))),
        retention: None,
        ..Default::default()
    }
}

/// Retry this exact request on reopen. Both independent windows have
/// already changed, even though only one output has caught up.
fn correct(engine: &Engine) -> Receipt {
    write(
        engine,
        "correction",
        vec![put("src", 0, 11.), put("other", 0, 22.)],
    )
}

/// Stop with one executor blocked inside its build and the other fully
/// built. The blocked executor never gets to publish or release its pin.
fn overlap(path: &Path, exit: Hook) {
    let (release, ready, total) = if path.ends_with("a") {
        (1, "b", 40.)
    } else {
        (0, "out", 20.)
    };
    let (executors, entered, gates) = gated(&["a", "b"]);
    let mut config = settings(false);
    config.repair.pass_rows = 16;
    config.repair.build_threads = 4;
    let store = DuckStore::open(path, &options()).unwrap();
    let engine = Engine::open(Arc::new(store), executors, config).unwrap();
    // Each ten-row window fills one build pass. A second window in a
    // single root could occupy both workers and prevent the other run.
    let rows = (0..10)
        .flat_map(|t| [put("src", t, 1.), put("other", t, 2.)])
        .collect();
    let seed = write(&engine, "seed", rows);
    engine.snapshot_after(seed, WAIT).unwrap();
    engine.flush().unwrap();
    assert!(engine.status().sealed_files > 0);
    let plan = Builder(sums())
        .instance("t", "b", &[("p", "b")], &[("x", "other")])
        .build();
    activate(&engine, "plan", plan);
    let mut started = [
        entered.recv_timeout(WAIT).unwrap(),
        entered.recv_timeout(WAIT).unwrap(),
    ];
    started.sort();
    assert_eq!(started, ["a", "b"]);
    let both = engine.status();
    assert_eq!(both.evaluator_pins, 2);
    let pin = both.oldest_evaluator_pin.unwrap();
    gates[release].send(()).unwrap();
    assert!(
        eventually(10, || {
            let s = engine.status();
            s.evaluator_pins == 1
                && s.backfilling.is_some_and(|b| b.instances_remaining == 1)
                && numbers_of(&engine.snapshot(), ready).len() == 1
        }),
        "{:?}",
        engine.status()
    );
    let receipt = correct(&engine);
    let at = engine.snapshot_after(receipt, WAIT).unwrap();
    assert_eq!(numbers_of(&at, ready), [(0, total)]);
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    let s = engine.status();
    assert_eq!(s.oldest_evaluator_pin, Some(pin));
    assert_eq!(s.settled, pin);
    assert!(pin < s.eligible);
    // One build result, both corrections and one live result.
    assert_eq!(s.change_log, 4);
    let epoch = engine.epochs_of(&[receipt]).unwrap()[0].unwrap();
    let expected = [
        receipt.sequence,
        epoch,
        s.published,
        s.settled,
        s.generation,
        s.change_log,
    ];
    fs::write(
        path.with_extension("expected"),
        serde_json::to_vec(&expected).unwrap(),
    )
    .unwrap();
    exit("overlap").unwrap();
    panic!("missing crash");
}

/// The committed sibling and source receipt must survive a hard exit.
/// Only the unfinished root needs to build after restart.
#[test]
fn interrupted_build_replays_beside_a_committed_sibling() {
    if let Some((path, exit)) = crash_child() {
        overlap(&path, exit);
    }
    for (key, held, ready, total) in [("a", "out", "b", 40.), ("b", "b", "out", 20.)] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(key);
        run_child(
            "engine::overlap::interrupted_build_replays_beside_a_committed_sibling",
            &path,
            "overlap",
        );
        let expected = fs::read(path.with_extension("expected")).unwrap();
        let [sequence, epoch, head, cut, generation, rows]: [u64; 6] =
            serde_json::from_slice(&expected).unwrap();
        let open = || {
            let store = DuckStore::open(&path, &options()).unwrap();
            Engine::open(
                Arc::new(store),
                executors(&Raising::default()),
                settings(true),
            )
            .unwrap()
        };
        let receipt = Receipt { sequence };
        for _ in 0..2 {
            let engine = open();
            let s = engine.status();
            assert_eq!(
                [
                    s.accepted,
                    s.applied,
                    s.published,
                    s.settled,
                    s.generation,
                    s.change_log
                ],
                [sequence, sequence, head, cut, generation, rows]
            );
            assert_eq!(s.evaluator_pins, 0);
            assert!(
                s.settled <= s.eligible && s.evaluated <= s.eligible && s.eligible <= s.published
            );
            assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(epoch)]);
            assert!(numbers_of(&engine.snapshot(), held).is_empty());
            assert_eq!(numbers_of(&engine.snapshot(), ready), [(0, total)]);
            engine.close(false).unwrap();
        }
        let engine = open();
        assert_eq!(correct(&engine), receipt);
        for _ in 0..4 {
            if engine.step().unwrap().is_none() {
                break;
            }
        }
        engine.flush().unwrap();
        let done = engine.status();
        assert!(done.backfilling.is_none());
        assert_eq!((done.change_log, done.settled), (0, done.published));
        assert!(done.generation > generation);
        assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.)]);
        assert_eq!(numbers_of(&engine.snapshot(), "b"), [(0, 40.)]);
        assert!(numbers_of(&engine.snapshot_at(head).unwrap(), held).is_empty());
        engine.close(false).unwrap();
    }
}
