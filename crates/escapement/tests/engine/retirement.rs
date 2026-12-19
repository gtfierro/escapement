//! A name can be released and reused while snapshots, evaluator turns
//! and immutable files from its previous lifetime still exist.

mod lifecycle;
mod sources;

use super::epochs::gated;
use super::layout10_crash::fail_once;
use crate::common::fixture::{
    Builder, Raising, activate, built, executors, numbers_of, put, sums, write,
};
use crate::common::settings;
use escapement::geometry::Interval;
use escapement::plan::Plan;
use escapement::series::{Changes, Publication, Store, StreamKind};
use escapement::store::{DuckStore, Hooks, Options};
use escapement::{Engine, Error};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(15);

fn options(sealed: bool) -> Options {
    let mut options = Options {
        retention: None,
        ..Options::default()
    };
    options.storage.stream_groups = 1;
    options.storage.seal_after = sealed.then_some(1);
    options
}

fn open(path: &Path, options: &Options) -> (Arc<DuckStore>, Engine) {
    let store = Arc::new(DuckStore::open(path, options).unwrap());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    (store, engine)
}

#[test]
fn names_resolve_at_the_snapshot_even_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let options = options(true);
    let (store, engine) = open(path, &options);
    write(&engine, "w", vec![put("src", 1, 20.)]);
    activate(&engine, "first", sums());
    engine.step().unwrap();
    engine.flush().unwrap();
    let old = engine.snapshot();
    let catalog = store.streams().unwrap();
    let first = catalog.id("out").unwrap();

    // A failed activation must not leak the ending into the cache.
    let empty = Plan::default();
    let changes = Changes::new(old.epoch());
    let removal = Publication::new(&[], &changes).activating(&empty);
    assert!(
        store
            .publish_with(old.epoch() + 1, &removal, &mut || {
                Err(escapement::series::Error::Invalid("rollback".into()))
            })
            .is_err()
    );
    assert_eq!(catalog.id("out"), Some(first));
    assert_eq!(store.published().unwrap(), old.epoch());

    activate(&engine, "end", empty);
    engine.step().unwrap();
    let gap = engine.snapshot();
    assert_eq!(catalog.id("out"), None);
    assert!(matches!(
        gap.describe(Some(&["out"])),
        Err(Error::NotFound(_))
    ));
    assert!(numbers_of(&gap, "out").is_empty());
    assert_eq!(engine.status().change_log, 0);
    assert!(
        store
            .changed_since(old.epoch(), gap.epoch())
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        gap.changed_since(old.epoch(), None).unwrap()["out"],
        Interval::ALL.into()
    );

    let again = activate(&engine, "again", sums());
    engine.step().unwrap();
    let second = catalog.id("out").unwrap();
    assert_ne!(first, second);
    let starting = engine.snapshot_applied(again, WAIT).unwrap();
    assert!(numbers_of(&starting, "out").is_empty());
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.)]);
    let revised = Builder(sums())
        .parameter("t", "a", "revision", 2.into())
        .build();
    let revision = activate(&engine, "revision", revised);
    engine.step().unwrap();
    assert_eq!(catalog.id("out"), Some(second));
    assert_eq!(
        numbers_of(&engine.snapshot_applied(revision, WAIT).unwrap(), "out"),
        [(0, 20.)]
    );

    // Queue both requests before driving either. Admission must already
    // know the old owner will be gone by the time this write is applied.
    activate(&engine, "end-again", Plan::default());
    write(&engine, "claim", vec![put("out", 5, 99.)]);
    engine.step().unwrap();
    engine.step().unwrap();
    let (third, kind) = catalog.get("out").unwrap();
    assert!(third > second && second > first);
    assert_eq!(kind, StreamKind::Source);
    assert_eq!(numbers_of(&old, "out"), [(0, 20.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(5, 99.)]);
    assert_eq!(
        engine
            .snapshot()
            .changed_since(old.epoch(), Some(&["out"]))
            .unwrap()["out"],
        Interval::ALL.into()
    );
    engine.flush().unwrap();
    let epochs = (old.epoch(), gap.epoch(), starting.epoch());
    drop((old, gap, starting, store));
    engine.close(false).unwrap();
    let (store, engine) = open(path, &options);
    let catalog = store.streams().unwrap();
    assert_eq!(catalog.at(epochs.0).id("out"), Some(first));
    assert_eq!(catalog.at(epochs.1).id("out"), None);
    assert_eq!(catalog.at(epochs.2).id("out"), Some(second));
    assert_eq!(catalog.id("out"), Some(third));
    let prior = engine.snapshot_at(epochs.0).unwrap();
    assert_eq!(
        prior.describe(Some(&["out"])).unwrap()[0].kind,
        StreamKind::Derived
    );
    assert_eq!(numbers_of(&prior, "out"), [(0, 20.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "out"), [(5, 99.)]);
    engine.close(false).unwrap();
}

/// Inspect the physical catalog between opens, including the exact
/// identities of files that a derived retirement must leave untouched.
fn manifest(path: &Path) -> Vec<(String, String, String)> {
    let db = duckdb::Connection::open(path.join("catalog.duckdb")).unwrap();
    read_manifest(&db)
}

/// Use a connection from the store while it is open. Windows denies
/// a second independent open of the same DuckDB catalog.
fn read_manifest(db: &duckdb::Connection) -> Vec<(String, String, String)> {
    db.prepare("SELECT kind,file_id,digest FROM segments ORDER BY kind,file_id")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap()
}

#[test]
fn floor_releases_native_and_mixed_groups_without_reusing_the_highest_id() {
    for sealed in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let options = options(sealed);
        let (store, engine) = open(path, &options);
        write(&engine, "w", vec![put("src", 1, 20.)]);
        engine.step().unwrap();
        let pair = Builder(sums())
            .instance("t", "z", &[("p", "z")], &[("x", "src")])
            .build();
        activate(&engine, "two", pair.clone());
        engine.step().unwrap();
        engine.flush().unwrap();
        let old = engine.snapshot().epoch();
        let retired = store.streams().unwrap().id("z").unwrap();
        assert_eq!(retired.0 + 1, store.streams().unwrap().next().0);
        drop(store);
        engine.close(false).unwrap();
        let before = manifest(path);
        if sealed {
            assert_eq!(before.len(), 2);
        }

        let mut retry = options.clone();
        let inject = sealed
            || cfg!(feature = "replay-rebuild")
            || (cfg!(feature = "replay-profile")
                && std::env::var("ESCAPEMENT_REPLAY_RETIREMENT").as_deref() == Ok("rebuild"));
        if inject {
            // Fail the mixed-file stage or the native replacement before
            // commit. Retrying must find the original routing and survivors.
            let event = if sealed {
                "stage.written"
            } else {
                "retire.rebuilt"
            };
            retry.hooks = Hooks::new(
                Arc::new(|| i64::MAX),
                fail_once(event, std::io::ErrorKind::StorageFull),
            );
        }
        let (store, engine) = open(path, &retry);
        let pin = engine.snapshot_at(old).unwrap();
        activate(&engine, "one", sums());
        engine.step().unwrap();
        let target = engine.status().evaluated;
        assert_eq!(engine.prune(target).unwrap(), old);
        engine.flush().unwrap();
        assert_eq!(numbers_of(&pin, "z"), [(0, 20.)]);
        assert!(store.streams().unwrap().name(retired).is_some());
        drop(pin);
        assert_eq!(engine.prune(target).unwrap(), target);
        if inject {
            assert!(engine.flush().is_err());
            assert!(store.streams().unwrap().name(retired).is_some());
            assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.)]);
        }
        engine.flush().unwrap();
        assert_eq!(store.streams().unwrap().name(retired), None);
        assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 20.)]);
        assert_eq!(store.plan(old).unwrap(), pair);
        drop(store);
        engine.close(false).unwrap();
        let after = manifest(path);
        if sealed {
            assert_eq!(after.len(), 2);
            assert_eq!(before[1].0, "source");
            assert_eq!(before[1], after[1]);
            assert_ne!(before[0].1, after[0].1);
        }
        let (store, engine) = open(path, &options);
        assert_eq!(store.plan(old).unwrap(), pair);
        let proposed = [escapement::series::StreamInfo {
            id: retired,
            name: "new".into(),
            kind: StreamKind::Source,
        }];
        let base = store.published().unwrap();
        let changes = Changes::new(base);
        assert!(matches!(
            store.publish(base + 1, &Publication::new(&proposed, &changes)),
            Err(escapement::series::Error::StreamExists { .. })
        ));
        write(&engine, "claim", vec![put("z", 5, 99.)]);
        engine.step().unwrap();
        assert!(store.streams().unwrap().id("z").unwrap() > retired);
        assert_eq!(numbers_of(&engine.snapshot(), "z"), [(5, 99.)]);
        activate(&engine, "none", Plan::default());
        engine.step().unwrap();
        engine.prune(engine.status().evaluated).unwrap();
        engine.flush().unwrap();
        assert_eq!(engine.status().sealed_files, u64::from(sealed));
        engine.close(false).unwrap();
    }
}

#[test]
fn in_flight_write_cannot_cross_identical_plan_reactivation() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(DuckStore::open(dir.path(), &options(false)).unwrap());
    let (executors, entered, release) = gated(&["a"]);
    let engine = Engine::open(store.clone(), executors, settings(false)).unwrap();
    built(&engine, activate(&engine, "plan", sums()));
    let first = store.streams().unwrap().id("out").unwrap();
    let write = write(&engine, "w", vec![put("src", 1, 20.)]);
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    let source = engine.snapshot_applied(write, WAIT).unwrap().epoch();
    activate(&engine, "end", Plan::default());
    let again = activate(&engine, "again", sums());
    let applied = engine.snapshot_applied(again, WAIT).unwrap();
    assert_ne!(store.streams().unwrap().id("out"), Some(first));
    assert!(
        applied.describe(Some(&["out"])).unwrap()[0]
            .behind
            .is_some()
    );
    release[0].send(()).unwrap();
    let done = built(&engine, again);
    let stale = engine
        .epochs(applied.epoch(), 20)
        .unwrap()
        .into_iter()
        .find(|r| r.evaluated == source)
        .unwrap();
    assert!(
        store
            .changed_since(stale.epoch - 1, stale.epoch)
            .unwrap()
            .is_empty()
    );
    assert_eq!(numbers_of(&done, "out"), [(0, 20.)]);
    engine.close(true).unwrap();
}

#[test]
fn a_paused_build_cannot_publish_into_a_source_with_the_same_name() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(DuckStore::open(dir.path(), &options(false)).unwrap());
    let (executors, entered, release) = gated(&["a"]);
    let engine = Engine::open(store.clone(), executors, settings(false)).unwrap();
    write(&engine, "seed", vec![put("src", 1, 20.)]);
    activate(&engine, "start", sums());
    assert_eq!(entered.recv_timeout(WAIT).unwrap(), "a");
    let old = store.streams().unwrap().id("out").unwrap();
    activate(&engine, "withdraw", Plan::default());
    let claim = write(&engine, "claim", vec![put("out", 7, 90.)]);
    let applied = engine.snapshot_applied(claim, WAIT).unwrap();
    release[0].send(()).unwrap();
    let done = built(&engine, claim);
    assert_eq!(numbers_of(&done, "out"), [(7, 90.)]);
    assert!(store.maintenance(done.epoch()).unwrap().is_empty());
    assert!(
        !store
            .changed_since(applied.epoch(), done.epoch())
            .unwrap()
            .contains_key(&old)
    );
    engine.close(true).unwrap();
}
