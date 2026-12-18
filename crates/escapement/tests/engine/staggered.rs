//! Force two independent build passes to pin different eligible epochs.
//! The oldest remaining pass limits settlement, even when a live pass
//! has advanced the cursor and repaired a sibling's output.

use super::epochs::gated;
use crate::common::fixture::{Builder, activate, numbers_of, put, sums, write};
use crate::common::{eventually, settings, versions};
use escapement::store::{DuckStore, Options, StoragePolicy};
use escapement::{Engine, Error};
use std::{sync::Arc, time::Duration};

const WAIT: Duration = Duration::from_secs(10);

/// Three roots compete for two build slots. Finishing the middle root
/// advances E and frees a slot for the younger pass without disturbing
/// the oldest one. Reverse the completion order to expose both pins.
#[test]
fn settlement_tracks_the_oldest_remaining_build() {
    for younger_first in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let options = Options {
            storage: StoragePolicy {
                stream_groups: 1,
                seal_after: Some(0),
                settlement_rows: 2,
                ..Default::default()
            },
            retention: None,
            ..Default::default()
        };
        let store = DuckStore::open(dir.path(), &options).unwrap();
        let (executors, entered, release) = gated(&["a", "b", "c"]);
        let mut config = settings(false);
        // Each ten-row bucket consumes the entire root budget (eight
        // rows), so the three runs belong to separate build passes.
        config.repair.pass_rows = 16;
        config.repair.build_threads = 4;
        let engine = Engine::open(Arc::new(store), executors, config).unwrap();
        let rows = (0..10)
            .flat_map(|t| [put("src", t, 1.), put("middle", t, 2.), put("last", t, 3.)])
            .collect();
        let seed = write(&engine, "seed", rows);
        engine.snapshot_after(seed, WAIT).unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.status().sealed_files, 1);
        let plan = Builder(sums())
            .instance("t", "b", &[("p", "bridge")], &[("x", "middle")])
            .instance("t", "c", &[("p", "young")], &[("x", "last")])
            .build();
        activate(&engine, "plan", plan);
        let mut started = [
            entered.recv_timeout(WAIT).unwrap(),
            entered.recv_timeout(WAIT).unwrap(),
        ];
        started.sort();
        assert_eq!(started, ["a", "b"]);
        let initial = engine.status();
        let older = initial.eligible;
        assert_eq!(initial.oldest_evaluator_pin, Some(older));
        assert_eq!(initial.evaluator_pins, 2);

        release[1].send(()).unwrap();
        assert_eq!(entered.recv_timeout(WAIT).unwrap(), "c");
        let both = engine.status();
        let younger = both.eligible;
        assert!(younger > older);
        assert_eq!(both.oldest_evaluator_pin, Some(older));
        assert_eq!(both.evaluator_pins, 2);
        assert_eq!(numbers_of(&engine.snapshot(), "bridge"), [(0, 20.)]);
        assert!(matches!(engine.flush(), Err(Error::Refused(_))));
        assert_eq!(engine.status().settled, older);

        let (first, held, ready, pending, cut, sum) = if younger_first {
            (2, 0, "young", "out", older, 60.)
        } else {
            (0, 2, "out", "young", younger, 20.)
        };
        release[first].send(()).unwrap();
        assert!(
            eventually(10, || {
                let s = engine.status();
                s.evaluator_pins == 1 && s.backfilling.is_some_and(|b| b.instances_remaining == 1)
            }),
            "{:?}",
            engine.status()
        );
        assert_eq!(engine.status().oldest_evaluator_pin, Some(cut));

        // One source change invalidates the held build. The other must
        // become visible immediately through its sibling's live pass.
        let receipt = write(
            &engine,
            "correct",
            vec![put("src", 0, 11.), put("last", 0, 33.)],
        );
        let live = engine.snapshot_after(receipt, WAIT).unwrap();
        assert_eq!(numbers_of(&live, ready), [(0, sum)]);
        assert!(numbers_of(&live, pending).is_empty());
        assert!(matches!(engine.flush(), Err(Error::Refused(_))));
        let blocked = engine.status();
        assert_eq!(blocked.oldest_evaluator_pin, Some(cut));
        assert_eq!(blocked.settled, cut);
        assert!(blocked.eligible > younger);
        // The ready output, two corrections and the live result remain.
        // The bridge also remains if the oldest build still holds its pin.
        assert_eq!(blocked.change_log, if younger_first { 5 } else { 4 });

        release[held].send(()).unwrap();
        let done = engine.snapshot_built(receipt, WAIT).unwrap();
        engine.flush().unwrap();
        let drained = engine.status();
        assert_eq!(drained.evaluator_pins, 0);
        assert_eq!(drained.settled, drained.published);
        assert_eq!(drained.change_log, 0);
        assert_eq!(numbers_of(&done, "out"), [(0, 20.)]);
        assert_eq!(numbers_of(&done, "bridge"), [(0, 20.)]);
        assert_eq!(numbers_of(&done, "young"), [(0, 60.)]);
        // Reconciliation must never have published the stale result,
        // even briefly before a later pass rebuilt the correct value.
        assert_eq!(versions(&done, Some(&[pending]), None).len(), 1);
        assert!(numbers_of(&live, pending).is_empty());
        engine.close(true).unwrap();
    }
}

/// Two build passes in flight do not wait for each other's runs: each
/// runs on a rayon pool lent to it alone (`repair::schedule::Lent`). On a
/// pool they shared, a thread waiting in one pass ran the other's queued
/// work, so a pass whose own runs had ended could not commit until a run
/// of the other pass returned. With one build thread a shared pool shows
/// it at once: the held run takes the only thread and the other pass's
/// run never starts.
#[test]
fn build_passes_in_flight_do_not_wait_for_each_others_runs() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        storage: StoragePolicy {
            stream_groups: 1,
            seal_after: Some(0),
            settlement_rows: 2,
            ..Default::default()
        },
        retention: None,
        ..Default::default()
    };
    let store = DuckStore::open(dir.path(), &options).unwrap();
    let (executors, entered, release) = gated(&["a", "b"]);
    let mut config = settings(false);
    // A root's ten-row bucket spends a pass's budget, so the two roots
    // build in passes of their own, both in flight.
    config.repair.pass_rows = 16;
    config.repair.build_threads = 1;
    let engine = Engine::open(Arc::new(store), executors, config).unwrap();
    let rows = (0..10)
        .flat_map(|t| [put("src", t, 1.), put("middle", t, 2.)])
        .collect();
    let seed = write(&engine, "seed", rows);
    engine.snapshot_after(seed, WAIT).unwrap();
    let plan = Builder(sums())
        .instance("t", "b", &[("p", "bridge")], &[("x", "middle")])
        .build();
    let plan = activate(&engine, "plan", plan);
    let mut started = [
        entered.recv_timeout(WAIT).unwrap(),
        entered.recv_timeout(WAIT).unwrap(),
    ];
    started.sort();
    assert_eq!(started, ["a", "b"]);
    // Either pass commits while the other's run is held.
    release[1].send(()).unwrap();
    assert!(
        eventually(10, || numbers_of(&engine.snapshot(), "bridge")
            == [(0, 20.)]),
        "{:?}",
        engine.status()
    );
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    assert_eq!(engine.status().evaluator_pins, 1);
    release[0].send(()).unwrap();
    let done = engine.snapshot_built(plan, WAIT).unwrap();
    assert_eq!(numbers_of(&done, "out"), [(0, 10.)]);
    assert_eq!(numbers_of(&done, "bridge"), [(0, 20.)]);
    engine.close(true).unwrap();
}
