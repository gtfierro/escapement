//! Revise a plan while a build still owns the previous window geometry.
//! All three revisions share an output ID, so checking the latest rows
//! alone could miss a stale result later overwritten by the new build.

use super::epochs::gated;
use crate::common::fixture::{Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::{settings, versions};
use escapement::geometry::Window;
use escapement::series::{Store, Value};
use escapement::store::{DuckStore, Options, StoragePolicy};
use escapement::{Engine, Error};
use std::sync::Arc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(10);

/// The first build would emit anchors 0 and 5. Let the live pass for a
/// newer revision commit before releasing it. Only the newer build may
/// replace the original sum, even transiently or in retained history.
#[test]
fn superseded_build_cannot_publish_into_a_continuing_output() {
    let dir = tempfile::tempdir().unwrap();
    let options = Options {
        retention: None,
        storage: StoragePolicy {
            seal_after: Some(0),
            ..Default::default()
        },
        ..Default::default()
    };
    let open = || Arc::new(DuckStore::open(dir.path(), &options).unwrap());
    let manual = || Engine::open(open(), executors(&Raising::default()), settings(true)).unwrap();

    // Start with a sealed result that readers must continue to see
    // while the replacement is building.
    let engine = manual();
    write(
        &engine,
        "seed",
        vec![put("src", 1, 10.), put("src", 7, 20.)],
    );
    activate(&engine, "wide", sums());
    let original = engine.step().unwrap().unwrap();
    engine.flush().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 30.)]);
    assert_eq!(engine.status().sealed_files, 2);
    engine.close(false).unwrap();

    let store = open();
    let output = store.streams().unwrap().id("out").unwrap();
    let (workers, entered, release) = gated(&["a"]);
    let engine = Engine::open(store.clone(), workers, settings(false)).unwrap();
    let mut narrow = sums();
    narrow.templates.get_mut("t").unwrap().window = Window::buckets(0, 5).unwrap();
    let first = activate(&engine, "narrow", narrow.clone());
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    let pin = engine.status().oldest_evaluator_pin.unwrap();

    let mut instant = sums();
    instant.templates.get_mut("t").unwrap().window = Window::instant();
    let second = activate(&engine, "instant", instant.clone());
    let live = engine.snapshot_after(second, WAIT).unwrap();
    assert_eq!(live.plan().unwrap(), instant);
    assert_eq!(numbers_of(&live, "out"), [(0, 30.)]);
    assert!(pin < live.epoch());
    assert!(matches!(engine.flush(), Err(Error::Refused(_))));
    assert_eq!(engine.status().settled, pin);
    release[0].send(()).unwrap();

    let done = engine.snapshot_built(second, WAIT).unwrap();
    let replacement = done.epoch();
    let receipts = [first, second];
    let applied = engine.epochs_of(&receipts).unwrap();
    let check = |engine: &Engine| {
        assert_eq!(engine.epochs_of(&receipts).unwrap(), applied);
        for (receipt, plan) in [(first, &narrow), (second, &instant)] {
            let at = engine.snapshot_applied(receipt, WAIT).unwrap();
            assert_eq!(&at.plan().unwrap(), plan);
            assert_eq!(numbers_of(&at, "out"), [(0, 30.)]);
        }
        let now = engine.snapshot();
        assert_eq!(now.plan().unwrap(), instant);
        assert_eq!(numbers_of(&now, "out"), [(1, 10.), (7, 20.)]);
        // A stale commit would end the original version too soon and
        // introduce a version at 5 even if the final build repaired it.
        assert_eq!(
            versions(&now, Some(&["out"]), None),
            [
                (
                    "out".into(),
                    0,
                    Value::Number(30.),
                    original,
                    Some(replacement)
                ),
                ("out".into(), 1, Value::Number(10.), replacement, None),
                ("out".into(), 7, Value::Number(20.), replacement, None),
            ]
        );
    };
    check(&engine);
    engine.flush().unwrap();
    let status = engine.status();
    assert_eq!((status.settled, status.change_log), (replacement, 0));
    assert_eq!(store.streams().unwrap().id("out"), Some(output));
    assert_eq!(numbers_of(&live, "out"), [(0, 30.)]);
    drop((live, done, store));
    engine.close(true).unwrap();

    let engine = manual();
    check(&engine);
    assert_eq!(activate(&engine, "instant", instant.clone()), second);
    assert!(engine.step().unwrap().is_none());
    engine.close(false).unwrap();
}
