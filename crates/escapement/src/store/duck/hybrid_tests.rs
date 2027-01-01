//! Physical integration tests. Stage net changes at the publication
//! boundary so these tests are independent of the driver and scheduler.

use super::{directory::Directory, read};
use crate::geometry::Interval;
use crate::series::{StreamId, StreamKind};
use crate::store::{Hooks, Options, StoragePolicy};
use duckdb::{Connection, params_from_iter};
use std::sync::{Arc, Mutex};

fn options() -> Options {
    Options {
        storage: StoragePolicy {
            partition_interval: 10,
            seal_after: Some(1),
            stream_groups: 2,
            ..Default::default()
        },
        hooks: Hooks::new(Arc::new(|| 1), Arc::new(|_| Ok(()))),
        ..Default::default()
    }
}

/// These are the five net results in the acceptance hand trace. A change
/// at t=0 belongs to the native span. Negative keys must read from files.
fn append(db: &Connection, q: u64) {
    let changes = match q {
        1 => {
            "INSERT INTO streams VALUES (0,'s','source',1,NULL),(1,'t','source',1,NULL);
            UPDATE stream_state SET next_id=2;
            INSERT INTO change_log VALUES (0,-1,90,NULL,1),(0,0,100,NULL,1),(1,-8,12,NULL,1);"
        }
        2 => "INSERT INTO change_log VALUES (0,-1,91,NULL,2),(0,0,NULL,'hot',2);",
        3 => "INSERT INTO change_log VALUES (0,-1,NULL,NULL,3),(0,-5,50,NULL,3);",
        4 => "INSERT INTO change_log VALUES (0,-1,92,NULL,4);",
        5 => "",
        _ => unreachable!(),
    };
    db.execute_batch(&format!(
        "BEGIN; {changes} UPDATE store_state SET published={q}; COMMIT;"
    ))
    .unwrap();
}

type Row = (i64, Option<f64>, Option<String>, u64);

fn rows(db: &Connection, plan: &read::Resolved) -> Vec<Row> {
    let mut statement = db
        .prepare(&format!(
            "SELECT event_time,value,text,since FROM {} ORDER BY event_time",
            plan.relation
        ))
        .unwrap();
    statement
        .query_map(params_from_iter(&plan.paths), |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })
        .unwrap()
        .collect::<duckdb::Result<Vec<_>>>()
        .unwrap()
}

/// Read under a fresh pin, and verify version ends independently of
/// the as-of query. A future replacement must never leak into an old Q.
fn check(store: &Directory, q: u64) {
    let conn = store.db.try_clone().unwrap();
    let snapshot = store.generations.snapshot(&conn, &store.hooks).unwrap();
    let streams = Some(&[StreamId(0)][..]);
    let view = read::as_of(
        &snapshot,
        &store.root,
        q,
        Interval::ALL,
        streams,
        &store.hooks,
    )
    .unwrap();
    let mut expected = Vec::new();
    if q >= 3 {
        expected.push((-5, Some(50.), None, 3));
    }
    if q != 3 {
        let (value, since) = match q {
            1 => (90., 1),
            2 => (91., 2),
            _ => (92., 4),
        };
        expected.push((-1, Some(value), None, since));
    }
    if q == 1 {
        expected.push((0, Some(100.), None, 1));
    } else {
        expected.push((0, None, Some("hot".into()), 2));
    }
    assert_eq!(rows(&snapshot, &view), expected, "as-of Q{q}");
    let versions = read::versions(
        &snapshot,
        &store.root,
        q,
        Interval::new(-1, 0),
        streams,
        None,
        &store.hooks,
    )
    .unwrap();
    let mut statement = snapshot
        .prepare(&format!(
            "SELECT since,until FROM {} ORDER BY since",
            versions.relation
        ))
        .unwrap();
    let actual = statement
        .query_map(params_from_iter(&versions.paths), |r| {
            Ok((r.get::<_, u64>(0)?, r.get::<_, Option<u64>>(1)?))
        })
        .unwrap()
        .collect::<duckdb::Result<Vec<_>>>()
        .unwrap();
    let expected = match q {
        1 => vec![(1, None)],
        2 => vec![(1, Some(2)), (2, None)],
        3 => vec![(1, Some(2)), (2, Some(3))],
        _ => vec![(1, Some(2)), (2, Some(3)), (4, None)],
    };
    assert_eq!(actual, expected, "versions through Q{q}");
}

fn initial(path: &std::path::Path) -> Directory {
    let mut store = Directory::open(path, &options()).unwrap();
    append(&store.db, 1);
    check(&store, 1);
    store.settle(1).unwrap();
    check(&store, 1);
    assert!(
        !store
            .seal(StreamKind::Source, Interval::new(0, 10), false)
            .unwrap()
    );
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-10, 0), false)
            .unwrap()
    );
    check(&store, 1);
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM segments").unwrap(),
        2
    );
    assert_eq!(
        super::count(
            &store.db,
            "SELECT count(*) FROM spans WHERE native_table IS NOT NULL"
        )
        .unwrap(),
        1
    );
    store
}

#[test]
fn held_reader_survives_two_replacements_and_reopen() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("crossing");
    let mut store = initial(&path);
    let reader = store.db.try_clone().unwrap();
    let held = store.generations.snapshot(&reader, &store.hooks).unwrap();
    let first = read::as_of(
        &held,
        &store.root,
        1,
        Interval::ALL,
        Some(&[StreamId(0)]),
        &store.hooks,
    )
    .unwrap();
    assert_eq!(first.paths.len(), 1);
    let old = std::path::Path::new(&first.paths[0]);
    let unaffected: String = store
        .db
        .query_row(
            "SELECT file_id FROM segments WHERE first_stream=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    append(&store.db, 2);
    append(&store.db, 3);
    for q in 1..=3 {
        check(&store, q);
    }
    // A second connection commits after the maintenance cut and before
    // its transaction publishes. This row must remain in the log.
    let writer = Mutex::new(Some(store.db.try_clone().unwrap()));
    store.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |event| {
            if event == "settle.cut"
                && let Some(db) = writer.lock().unwrap().take()
            {
                append(&db, 4);
            }
            Ok(())
        }),
    );
    store.settle(3).unwrap();
    assert_eq!(
        super::count(&store.db, "SELECT since FROM change_log").unwrap(),
        4
    );
    for q in 1..=4 {
        check(&store, q);
    }
    store.settle(4).unwrap();
    append(&store.db, 5);
    store.settle(5).unwrap();
    // Both identities belong to retired files. Neither may be treated as
    // abandoned staging work while this old snapshot still needs them.
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM staged_segments").unwrap(),
        2
    );
    assert_eq!(
        super::recovery::collect(&store.db, &store.root, &store.hooks).unwrap(),
        0
    );
    assert_eq!(
        store
            .generations
            .collect(&store.db, &store.root, &store.hooks)
            .unwrap(),
        0
    );
    assert!(old.exists());
    assert_eq!(
        rows(&held, &first),
        [(-1, Some(90.), None, 1), (0, Some(100.), None, 1)]
    );
    drop(held);
    drop(reader);
    assert_eq!(
        store
            .generations
            .collect(&store.db, &store.root, &store.hooks)
            .unwrap(),
        2
    );
    assert!(!old.exists());
    let same: String = store
        .db
        .query_row(
            "SELECT file_id FROM segments WHERE first_stream=1",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(same, unaffected);
    drop(store);
    let reopened = Directory::open(&path, &options()).unwrap();
    for q in 1..=5 {
        check(&reopened, q);
    }
}

#[test]
fn failed_swap_keeps_old_manifest_and_complete_log() {
    let parent = tempfile::tempdir().unwrap();
    let mut store = initial(parent.path());
    append(&store.db, 2);
    for at in [
        "swap.index",
        "swap.history",
        "swap.log_deleted",
        "swap.before_commit",
    ] {
        store.hooks = Hooks::new(
            Arc::new(|| 1),
            Arc::new(move |event| {
                if event == at {
                    Err(std::io::Error::other(at))
                } else {
                    Ok(())
                }
            }),
        );
        let failure = store.settle(2).unwrap_err();
        assert!(failure.to_string().contains(at), "{failure}");
        assert_eq!(
            super::count(&store.db, "SELECT count(*) FROM change_log").unwrap(),
            2
        );
        assert_eq!(
            super::count(&store.db, "SELECT count(*) FROM retired_segments").unwrap(),
            0
        );
        assert_eq!(
            super::count(&store.db, "SELECT settled FROM upkeep_state").unwrap(),
            1
        );
        check(&store, 1);
        check(&store, 2);
    }
    store.hooks = options().hooks;
    store.settle(2).unwrap();
    check(&store, 2);
}

/// A failed second COPY leaves one final name and one staging name.
/// Neither belongs to the manifest. Retry must settle both groups and
/// the native span in a single swap from the original log prefix.
#[test]
fn storage_full_on_second_group_preserves_the_complete_prefix() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("full");
    let mut store = initial(&path);
    append(&store.db, 2);
    store
        .db
        .execute_batch("INSERT INTO change_log VALUES (1,-8,13,NULL,2)")
        .unwrap();
    let written = AtomicUsize::new(0);
    store.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "stage.written" && written.fetch_add(1, Ordering::Relaxed) == 1 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "second COPY",
                ));
            }
            Ok(())
        }),
    );
    let failure = store.settle(2).unwrap_err();
    assert!(failure.to_string().contains("second COPY"), "{failure}");
    assert_eq!(path.join("segments/sources").read_dir().unwrap().count(), 3);
    assert_eq!(path.join("staging").read_dir().unwrap().count(), 1);
    drop(store);
    let mut store = Directory::open(&path, &options()).unwrap();
    assert_eq!(path.join("segments/sources").read_dir().unwrap().count(), 2);
    assert_eq!(path.join("staging").read_dir().unwrap().count(), 0);
    let state: (u64, u64, u64, u64) = store.db.query_row(
        "SELECT settled,generation,(SELECT count(*) FROM change_log),(SELECT count(*) FROM history) FROM upkeep_state",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
    ).unwrap();
    assert_eq!(state, (1, 2, 3, 0));
    check(&store, 1);
    check(&store, 2);
    assert_eq!(store.settle(2).unwrap(), (3, 3));
    let second = read::as_of(
        &store.db,
        &store.root,
        2,
        Interval::ALL,
        Some(&[StreamId(1)]),
        &store.hooks,
    )
    .unwrap();
    assert_eq!(rows(&store.db, &second), [(-8, Some(13.), None, 2)]);
    check(&store, 1);
    check(&store, 2);
}

/// Simulate the queue left after a long reader released its pin. Use
/// both directories and reverse ID order relative to retirement order.
#[test]
fn one_collection_turn_limits_unlinks_and_drains_oldest_first() {
    let parent = tempfile::tempdir().unwrap();
    let store = Directory::open(parent.path(), &options()).unwrap();
    let limit = super::generation::Generations::GC_BATCH;
    let total = 2 * limit + 1;
    let mut paths = Vec::new();
    let tx = store.db.unchecked_transaction().unwrap();
    for generation in 1..=total {
        let kind = if generation.is_multiple_of(2) {
            StreamKind::Source
        } else {
            StreamKind::Derived
        };
        let id = format!("{:032x}", total - generation);
        let path = format!("{}/{id}.parquet", super::segments::directory(kind));
        let full = store.root.join(&path);
        std::fs::write(&full, id.as_bytes()).unwrap();
        paths.push(full);
        let old =
            super::recovery::Retirement::select(&store.root, id.clone(), &path, kind).unwrap();
        tx.execute(
            "INSERT INTO staged_segments VALUES (?, ?, ?)",
            duckdb::params![id, kind.as_str(), old.token],
        )
        .unwrap();
        tx.execute(
            "INSERT INTO retired_segments VALUES (?, ?, ?, ?)",
            duckdb::params![id, path, kind.as_str(), generation as u64],
        )
        .unwrap();
    }
    tx.execute("UPDATE upkeep_state SET generation=?", [total as u64])
        .unwrap();
    tx.commit().unwrap();
    assert_eq!(
        store
            .generations
            .collect_batch(&store.db, &store.root, &store.hooks)
            .unwrap(),
        limit
    );
    for (i, path) in paths.iter().enumerate() {
        assert_eq!(path.exists(), i >= limit);
    }
    assert_eq!(
        store
            .generations
            .collect(&store.db, &store.root, &store.hooks)
            .unwrap(),
        total - limit
    );
    assert!(paths.iter().all(|path| !path.exists()));
}

/// Fail after unlink but before removing the durable retirement record.
/// Reopening must finish the interrupted collection without a second unlink.
#[test]
fn reopen_completes_interrupted_collection() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("gc");
    let mut store = initial(&path);
    append(&store.db, 2);
    store.settle(2).unwrap();
    let hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(|phase| {
            if phase == "gc.unlinked" {
                return Err(std::io::Error::other("interrupted collection"));
            }
            Ok(())
        }),
    );
    assert!(
        store
            .generations
            .collect(&store.db, &store.root, &hooks)
            .is_err()
    );
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM retired_segments").unwrap(),
        1
    );
    drop(store);
    let reopened = Directory::open(&path, &options()).unwrap();
    assert_eq!(
        super::count(&reopened.db, "SELECT count(*) FROM retired_segments").unwrap(),
        0
    );
    check(&reopened, 1);
    check(&reopened, 2);
}

/// An interrupted unlink can leave a valid retirement barrier long after
/// the original pathname was reused. Older catalogs can also lack proof
/// altogether. In both cases drain the work without claiming the bytes.
#[test]
fn recovery_preserves_replaced_and_unproven_retired_files() {
    use std::fs;
    for legacy in [false, true] {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("gc");
        let mut store = initial(&path);
        append(&store.db, 2);
        store.settle(2).unwrap();
        let retired: String = store
            .db
            .query_row("SELECT path FROM retired_segments", [], |r| r.get(0))
            .unwrap();
        let retired = path.join(retired);
        if legacy {
            store
                .db
                .execute_batch("DELETE FROM staged_segments")
                .unwrap();
        } else {
            // Keep the old inode alive across unlink even on filesystems
            // without birth times, so the test cannot depend on inode reuse.
            fs::hard_link(&retired, parent.path().join("held")).unwrap();
            let hooks = Hooks::new(
                Arc::new(|| 1),
                Arc::new(|phase| {
                    if phase == "gc.unlinked" {
                        return Err(std::io::Error::other("interrupted"));
                    }
                    Ok(())
                }),
            );
            assert!(
                store
                    .generations
                    .collect(&store.db, &store.root, &hooks)
                    .is_err()
            );
            assert!(!retired.exists());
            fs::write(&retired, b"unrelated").unwrap();
        }
        let bytes = fs::read(&retired).unwrap();
        drop(store);
        for _ in 0..2 {
            let store = Directory::open(&path, &options()).unwrap();
            assert_eq!(fs::read(&retired).unwrap(), bytes);
            for table in ["retired_segments", "staged_segments"] {
                assert_eq!(
                    super::count(&store.db, &format!("SELECT count(*) FROM {table}")).unwrap(),
                    0
                );
            }
            check(&store, 2);
        }
    }
}

/// Replace a name while staging is still live. Neither an error return
/// nor a restart may delete the replacement or install it in the manifest.
#[test]
fn changed_staging_and_destination_names_abort_the_whole_swap() {
    use std::fs;
    for (phase, folder) in [
        ("stage.written", "staging"),
        ("stage.dir_synced", "segments/sources"),
    ] {
        let parent = tempfile::tempdir().unwrap();
        let path = parent.path().join("store");
        let mut store = Directory::open(&path, &options()).unwrap();
        append(&store.db, 1);
        store.settle(1).unwrap();
        let dir = path.join(folder);
        let target = dir.clone();
        let moved = parent.path().join("moved");
        store.hooks = Hooks::new(
            Arc::new(|| 1),
            Arc::new(move |event| {
                if event == phase && !moved.exists() {
                    let file = fs::read_dir(&target)?.next().unwrap()?.path();
                    fs::rename(&file, &moved)?;
                    fs::write(file, b"unrelated")?;
                }
                Ok(())
            }),
        );
        let err = store
            .seal(StreamKind::Source, Interval::new(-10, 0), false)
            .unwrap_err();
        assert!(err.to_string().contains("changed"), "{err}");
        drop(store);
        let recovered = Directory::open(&path, &options()).unwrap();
        assert_eq!(
            super::count(&recovered.db, "SELECT count(*) FROM segments").unwrap(),
            0
        );
        assert_eq!(
            super::count(&recovered.db, "SELECT count(*) FROM staged_segments").unwrap(),
            0
        );
        let files = fs::read_dir(&dir)
            .unwrap()
            .map(|entry| fs::read(entry.unwrap().path()).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(files, [b"unrelated".to_vec()]);
        check(&recovered, 1);
    }
}

/// A damaged active file must stop startup before it reclaims any old file.
/// Altering one byte preserves the size and forces a digest comparison.
#[test]
fn damaged_manifest_file_blocks_collection() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("damaged");
    let mut store = initial(&path);
    append(&store.db, 2);
    store.settle(2).unwrap();
    let retired: String = store
        .db
        .query_row("SELECT path FROM retired_segments", [], |r| r.get(0))
        .unwrap();
    let live: String = store
        .db
        .query_row("SELECT path FROM segments WHERE first_stream=0", [], |r| {
            r.get(0)
        })
        .unwrap();
    let other: String = store
        .db
        .query_row("SELECT path FROM segments WHERE first_stream=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    let (stage, orphan) = unfinished(&store, &"e".repeat(32));
    drop(store);
    let reject = || {
        let error = Directory::open(&path, &options())
            .err()
            .expect("accepted damaged file");
        assert!(error.to_string().contains(&live), "{error}");
        assert!(path.join(&retired).is_file());
        assert!(stage.is_file() && orphan.is_file());
    };
    let file = path.join(&live);
    let mut bytes = std::fs::read(&file).unwrap();
    std::fs::remove_file(&file).unwrap();
    reject();
    std::fs::write(&file, &bytes[..bytes.len() / 2]).unwrap();
    reject();
    std::fs::copy(path.join(other), &file).unwrap();
    reject();
    bytes[0] ^= 1;
    std::fs::write(&file, bytes).unwrap();
    reject();
}

/// Files are checked several at once, but the error names the first damaged
/// file in the manifest every time.
#[test]
fn every_file_is_checked_and_the_first_damaged_one_is_named() {
    use crate::series::view::apply_and_publish;
    use crate::series::{Op, StreamInfo, Value};

    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("store");
    let store = super::DuckStore::open(&path, &options()).unwrap();
    let streams = [StreamInfo {
        id: StreamId(0),
        name: "s".into(),
        kind: StreamKind::Source,
    }];
    let puts: Vec<Op> = (1..=40)
        .map(|i| Op::Put {
            stream: StreamId(0),
            time: -100 * i,
            value: Value::Number(i as f64),
        })
        .collect();
    apply_and_publish(&store, &streams, &puts).unwrap();
    use crate::store::Upkeep;
    while store.maintain_once(1, false).unwrap() {}
    let files: Vec<String> = store
        .reader()
        .unwrap()
        .prepare("SELECT path FROM segments")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(|p| p.unwrap())
        .collect();
    assert_eq!(files.len(), 40);
    drop(store);
    drop(Directory::open(&path, &options()).unwrap());
    for damaged in [vec![39], vec![5, 6, 38], vec![0, 39]] {
        let whole: Vec<_> = damaged
            .iter()
            .map(|&i: &usize| {
                (
                    path.join(&files[i]),
                    std::fs::read(path.join(&files[i])).unwrap(),
                )
            })
            .collect();
        for (file, bytes) in &whole {
            let mut bytes = bytes.clone();
            let middle = bytes.len() / 2;
            bytes[middle] ^= 1;
            std::fs::write(file, bytes).unwrap();
        }
        for _ in 0..5 {
            let error = Directory::open(&path, &options()).err().unwrap();
            assert!(error.to_string().contains(&files[damaged[0]]), "{error}");
        }
        for (file, bytes) in &whole {
            std::fs::write(file, bytes).unwrap();
        }
    }
    drop(Directory::open(&path, &options()).unwrap());
}

/// One span has a tombstone for an existing key. The other changes a
/// newly inserted key twice, so it needs history but no native delete.
#[test]
fn native_delete_is_decided_per_span() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Directory::open(&dir.path().join("store"), &options()).unwrap();
    append(&store.db, 1);
    store.settle(1).unwrap();
    let deletes = Arc::new(Mutex::new(0));
    let observed = deletes.clone();
    store.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |event| {
            if event == "swap.native_delete" {
                *observed.lock().unwrap() += 1;
            }
            Ok(())
        }),
    );
    store
        .db
        .execute_batch(
            "INSERT INTO change_log VALUES (0,-1,NULL,NULL,2),(0,1,10,NULL,2),(0,1,20,NULL,3);
         UPDATE store_state SET published=3;",
        )
        .unwrap();
    assert_eq!(store.settle(3).unwrap().1, 3);
    assert_eq!(*deletes.lock().unwrap(), 1);
    assert_eq!(
        super::count(
            &store.db,
            "SELECT count(*) FROM history WHERE stream=0 AND
         ((event_time=-1 AND value=90 AND since=1 AND until=2)
          OR (event_time=1 AND value=10 AND since=2 AND until=3))"
        )
        .unwrap(),
        2
    );
    let view = read::as_of(
        &store.db,
        &store.root,
        3,
        Interval::ALL,
        Some(&[StreamId(0)]),
        &store.hooks,
    )
    .unwrap();
    assert_eq!(
        rows(&store.db, &view),
        vec![(0, Some(100.), None, 1), (1, Some(20.), None, 3)]
    );
}

/// Even a delete from an unevaluated epoch blocks first seal. Skip
/// that owner without preventing a later span or the other kind at the
/// same timestamp from sealing in the same cycle.
#[test]
fn pending_delete_defers_only_its_native_owner() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = Directory::open(&dir.path().join("store"), &options()).unwrap();
    store
        .db
        .execute_batch(
            "INSERT INTO streams VALUES (0,'s','source',1,NULL),(1,'d','derived',1,NULL);
         UPDATE stream_state SET next_id=2;
         INSERT INTO change_log VALUES (0,-11,1,NULL,1),(1,-11,2,NULL,1),(0,-1,3,NULL,1);
         UPDATE store_state SET published=1;",
        )
        .unwrap();
    store.settle(1).unwrap();
    store
        .db
        .execute_batch(
            "INSERT INTO change_log VALUES (0,-11,NULL,NULL,2);
         UPDATE store_state SET published=2;",
        )
        .unwrap();
    assert!(store.seal_next(None, true).unwrap());
    assert!(store.seal_next(None, true).unwrap());
    assert!(!store.seal_next(None, true).unwrap());
    assert_eq!(
        super::count(
            &store.db,
            "SELECT count(*) FROM spans WHERE native_table IS NOT NULL AND kind='source' AND lo=-20"
        )
        .unwrap(),
        1
    );
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM change_log").unwrap(),
        1
    );
    store.settle(2).unwrap();
    assert!(store.seal_next(None, true).unwrap());
}

/// Flush can settle each pass while the slowest unfinished instance
/// holds the derived suffix native, even across a restart.
#[test]
fn derived_first_seal_follows_the_earliest_active_frontier() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("build");
    let mut store = Directory::open(&path, &options()).unwrap();
    let early = Interval::new(-20, -10);
    let late = Interval::new(-10, 0);
    let derived = StreamKind::Derived;
    store
        .db
        .execute_batch(
            "INSERT INTO streams VALUES (0,'s','source',1,NULL),(1,'d','derived',1,NULL);
         UPDATE stream_state SET next_id=2;
         INSERT INTO change_log VALUES (0,-11,1,NULL,1),(1,-11,2,NULL,1),(1,-1,3,NULL,1);
         INSERT INTO maintenance VALUES
             ('t','a','',0,-10,NULL,1,NULL),
             ('t','b','',0,NULL,NULL,1,NULL);
         UPDATE store_state SET published=1;",
        )
        .unwrap();
    store.settle(1).unwrap();
    assert!(store.seal(StreamKind::Source, early, false).unwrap());
    assert!(!store.seal(derived, early, true).unwrap());
    assert_eq!(store.generations.stats().parquet_rows, 1);
    drop(store);

    let mut store = Directory::open(&path, &options()).unwrap();
    assert!(!store.seal_next(None, true).unwrap());
    store
        .db
        .execute_batch(
            "UPDATE maintenance SET until=2 WHERE instance='b';
         INSERT INTO change_log VALUES (1,-12,4,NULL,2);
         UPDATE store_state SET published=2;",
        )
        .unwrap();
    // The frontier alone cannot release a span with unsettled output.
    assert!(!store.seal_next(None, true).unwrap());
    store.settle(2).unwrap();
    assert!(store.seal(derived, early, true).unwrap());
    assert!(!store.seal(derived, late, false).unwrap());
    store
        .db
        .execute_batch(
            "UPDATE maintenance SET until=3 WHERE instance='a';
         INSERT INTO maintenance VALUES ('t','a','',2,NULL,'{}',3,NULL);
         UPDATE store_state SET published=3;",
        )
        .unwrap();
    store.settle(3).unwrap();
    assert!(store.seal(derived, late, false).unwrap());
    // Counters reset on open. Only the three derived keys were written since.
    assert_eq!(store.generations.stats().parquet_rows, 3);
}

/// Deleting the last derived key leaves a sealed route with no file.
/// Reinsertion must use that route and leave the source generation intact.
#[test]
fn empty_derived_span_remains_sealed_and_independent() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("empty");
    let mut store = Directory::open(&path, &options()).unwrap();
    let span = Interval::new(-10, 0);
    store
        .db
        .execute_batch(
            "INSERT INTO streams VALUES (0,'s','source',1,NULL),(1,'d','derived',1,NULL);
         UPDATE stream_state SET next_id=2;
         INSERT INTO change_log VALUES (0,-1,1,NULL,1),(1,-1,2,NULL,1);
         UPDATE store_state SET published=1;",
        )
        .unwrap();
    store.settle(1).unwrap();
    for kind in [StreamKind::Source, StreamKind::Derived] {
        assert!(store.seal(kind, span, false).unwrap());
    }
    let source = |db: &Connection| -> String {
        db.query_row(
            "SELECT file_id FROM segments WHERE kind='source'",
            [],
            |r| r.get(0),
        )
        .unwrap()
    };
    let original = source(&store.db);
    store
        .db
        .execute_batch(
            "INSERT INTO change_log VALUES (1,-1,NULL,NULL,2);
         UPDATE store_state SET published=2;",
        )
        .unwrap();
    store.settle(2).unwrap();
    assert_eq!(
        super::count(
            &store.db,
            "SELECT count(*) FROM segments WHERE kind='derived'"
        )
        .unwrap(),
        0
    );
    drop(store);
    let mut store = Directory::open(&path, &options()).unwrap();
    store
        .db
        .execute_batch(
            "INSERT INTO change_log VALUES (1,-2,4,NULL,3);
         UPDATE store_state SET published=3;",
        )
        .unwrap();
    store.settle(3).unwrap();
    assert_eq!(source(&store.db), original);
    assert_eq!(
        super::count(
            &store.db,
            "SELECT count(*) FROM spans WHERE native_table IS NOT NULL"
        )
        .unwrap(),
        0
    );
    let conn = store.db.try_clone().unwrap();
    let tx = store.generations.snapshot(&conn, &store.hooks).unwrap();
    for (q, expected) in [
        (1, vec![(-1, Some(2.), None, 1)]),
        (2, vec![]),
        (3, vec![(-2, Some(4.), None, 3)]),
    ] {
        let plan = read::as_of(
            &tx,
            &store.root,
            q,
            span,
            Some(&[StreamId(1)]),
            &store.hooks,
        )
        .unwrap();
        assert_eq!(rows(&tx, &plan), expected);
    }
}

/// A missing sparse range would make a targeted read omit a file while
/// an all-stream scan still found it. Reject this catalog on open.
#[test]
fn missing_index_range_fails_closed() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("index");
    let store = initial(&path);
    let id: String = store
        .db
        .query_row(
            "SELECT file_id FROM stream_ranges WHERE stream=0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    store
        .db
        .execute("DELETE FROM stream_ranges WHERE stream=0", [])
        .unwrap();
    drop(store);
    let error = Directory::open(&path, &options())
        .err()
        .expect("accepted incomplete index");
    assert!(error.to_string().contains(&id), "{error}");
}

/// Simulate an interrupted no-clobber rename where both links survived.
fn unfinished(store: &Directory, id: &str) -> (std::path::PathBuf, std::path::PathBuf) {
    let staging = store.root.join(format!("staging/{id}.part"));
    let final_path = store.root.join(format!("segments/sources/{id}.parquet"));
    let file = std::fs::File::create_new(&staging).unwrap();
    super::recovery::register(&store.db, id, StreamKind::Source, &file).unwrap();
    std::fs::hard_link(&staging, &final_path).unwrap();
    (staging, final_path)
}

#[test]
fn interrupted_orphan_collection_retries_without_touching_other_files() {
    use std::fs;
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("orphans");
    let store = initial(&path);
    let (stage, final_path) = unfinished(&store, &"a".repeat(32));
    let (replaced, other) = unfinished(&store, &"b".repeat(32));
    // The old inode still has another link. Replacing one path with an
    // unrelated regular file must not give us permission to delete it.
    fs::remove_file(&replaced).unwrap();
    fs::write(&replaced, b"unrelated").unwrap();
    let decoy = path.join(format!("segments/derived/{}.parquet", "c".repeat(32)));
    fs::write(&decoy, b"mine").unwrap();
    #[cfg(unix)]
    let (link, outside) = {
        let (_, link) = unfinished(&store, &"d".repeat(32));
        let outside = parent.path().join("outside");
        fs::write(&outside, b"outside").unwrap();
        fs::remove_file(&link).unwrap();
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        (link, outside)
    };
    drop(store);
    for phase in ["orphan.before_unlink", "orphan.unlinked"] {
        let mut broken = options();
        broken.hooks = Hooks::new(
            Arc::new(|| 1),
            Arc::new(move |event| {
                if event == phase {
                    Err(std::io::Error::other(phase))
                } else {
                    Ok(())
                }
            }),
        );
        let err = Directory::open(&path, &broken).err().expect("GC skipped");
        assert!(err.to_string().contains(phase), "{err}");
    }
    for _ in 0..2 {
        let recovered = Directory::open(&path, &options()).unwrap();
        assert_eq!(
            super::count(&recovered.db, "SELECT count(*) FROM staged_segments").unwrap(),
            0
        );
        assert!(!stage.exists() && !final_path.exists() && !other.exists());
        assert_eq!(fs::read(&replaced).unwrap(), b"unrelated");
        assert_eq!(fs::read(&decoy).unwrap(), b"mine");
        #[cfg(unix)]
        {
            assert!(link.is_symlink());
            assert_eq!(fs::read(&outside).unwrap(), b"outside");
        }
        check(&recovered, 1);
    }
}

/// If a file is replaced after selection, the final check must protect
/// its new owner even when the relative path still looks valid.
#[test]
fn replacing_a_staging_path_during_cleanup_preserves_the_replacement() {
    use std::fs;
    let parent = tempfile::tempdir().unwrap();
    let store = initial(parent.path());
    let (staging, final_path) = unfinished(&store, &"f".repeat(32));
    let replace = staging.clone();
    let hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "orphan.before_unlink" && replace.metadata()?.len() == 0 {
                fs::remove_file(&replace)?;
                fs::write(&replace, b"replacement")?;
            }
            Ok(())
        }),
    );
    assert_eq!(
        super::recovery::collect(&store.db, &store.root, &hooks).unwrap(),
        1
    );
    assert_eq!(fs::read(staging).unwrap(), b"replacement");
    assert!(!final_path.exists());
}

/// The existing file crosses DuckDB's row group size. Both the untouched
/// keys and the prior versions of replaced keys must survive the rewrite.
#[test]
fn large_sealed_rewrite_preserves_unmodified_rows_and_history() {
    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("large-rewrite");
    let mut options = options();
    options.storage.partition_interval = 1_000_000;
    options.storage.stream_groups = 1;
    let mut store = Directory::open(&path, &options).unwrap();
    store
        .db
        .execute_batch(
            "INSERT INTO streams VALUES (0,'s','source',1,NULL);
         UPDATE stream_state SET next_id=1;
         INSERT INTO change_log SELECT 0,i-500000,i,NULL,1 FROM range(300000) t(i);
         UPDATE store_state SET published=1;",
        )
        .unwrap();
    store.settle(1).unwrap();
    assert!(
        store
            .seal(StreamKind::Source, Interval::new(-1_000_000, 0), false)
            .unwrap()
    );
    store
        .db
        .execute_batch(
            "INSERT INTO change_log SELECT 0,i-500000,i+1,NULL,2 FROM range(150000) t(i);
         INSERT INTO change_log VALUES (0,-200001,NULL,NULL,2),(0,-1,NULL,'added',2);
         UPDATE store_state SET published=2;",
        )
        .unwrap();
    store.settle(2).unwrap();
    drop(store);
    let store = Directory::open(&path, &options).unwrap();
    assert_eq!(
        super::count(&store.db, "SELECT sum(n) FROM segments").unwrap(),
        300000
    );
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM history WHERE until=2").unwrap(),
        150001
    );
    for epoch in [1, 2] {
        let plan = read::as_of(
            &store.db,
            &store.root,
            epoch,
            Interval::ALL,
            None,
            &store.hooks,
        )
        .unwrap();
        let actual = rows(&store.db, &plan);
        assert_eq!(actual.len(), 300000);
        for (i, row) in actual.into_iter().enumerate() {
            if epoch == 2 && i == 299999 {
                assert_eq!(row, (-1, None, Some("added".to_owned()), 2));
            } else {
                let changed = u64::from(epoch == 2 && i < 150000);
                assert_eq!(
                    row,
                    (
                        i as i64 - 500000,
                        Some((i as u64 + changed) as f64),
                        None,
                        1 + changed
                    )
                );
            }
        }
    }
}

/// A discrepancy with the committed manifest must leave the original
/// segment and the unsettled correction available for diagnosis and retry.
#[test]
fn sealed_rewrite_rejects_inconsistent_input_count() {
    let parent = tempfile::tempdir().unwrap();
    let mut store = initial(&parent.path().join("count"));
    append(&store.db, 2);
    store.db.execute_batch("UPDATE segments SET n=n+1").unwrap();
    let err = store.settle(2).unwrap_err();
    assert!(err.to_string().contains("sealed rewrite"), "{err}");
    assert_eq!(
        super::count(&store.db, "SELECT settled FROM upkeep_state").unwrap(),
        1
    );
    assert_eq!(
        super::count(&store.db, "SELECT count(*) FROM change_log").unwrap(),
        2
    );
    store.db.execute_batch("UPDATE segments SET n=n-1").unwrap();
    check(&store, 1);
    store.settle(2).unwrap();
    check(&store, 2);
}

/// Simulate a different writer before the first seal inspects, hashes
/// or publishes any bytes. Preserve the staging inode and never change
/// a live file. The replacement uses the ordinary Zstandard writer.
fn snappy_inputs(root: &std::path::Path) -> Hooks {
    let staging = root.join("staging");
    Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |phase| {
            if phase == "stage.written" {
                let paths = std::fs::read_dir(&staging)?
                    .map(|entry| entry.map(|e| e.path()))
                    .collect::<std::io::Result<Vec<_>>>()?;
                assert_eq!(paths.len(), 1);
                let db = Connection::open_in_memory().unwrap();
                super::configure(&db, None, None).unwrap();
                let tmp = tempfile::tempdir()?;
                let encoded = tmp.path().join("input.parquet");
                db.execute(
                    "CREATE TABLE input_rows AS
                     SELECT * FROM read_parquet(?, hive_partitioning=false)",
                    [paths[0].to_str().unwrap()],
                )
                .unwrap();
                db.execute(
                    "COPY (SELECT * FROM input_rows ORDER BY stream,event_time)
                     TO ? (FORMAT PARQUET, COMPRESSION SNAPPY)",
                    [encoded.to_str().unwrap()],
                )
                .unwrap();
                std::fs::copy(encoded, &paths[0])?;
            }
            Ok(())
        }),
    )
}

/// Inspect all column chunks, including the nullable text payload.
fn check_codec(db: &Connection, path: &std::path::Path, expected: &str) {
    let matches: bool = db
        .query_row(
            "SELECT count(*) > 0 AND bool_and(compression = ?) FROM parquet_metadata(?)",
            [expected, path.to_str().unwrap()],
            |r| r.get(0),
        )
        .unwrap();
    assert!(matches, "expected {expected} in {}", path.display());
}

/// Change two stream groups into three time ranges without changing an
/// epoch. A correction published during preparation must use the new time
/// boundaries on settlement. The old reader still owns both input files.
#[test]
fn pinned_reader_survives_regrouping_and_a_late_correction() {
    use super::recovery::Retirement;
    use super::segments::{PreparedSet, SegmentSpec, stage_sorted};

    let parent = tempfile::tempdir().unwrap();
    let path = parent.path().join("regroup");
    let mut store = Directory::open(&path, &options()).unwrap();
    append(&store.db, 1);
    store
        .db
        .execute_batch("INSERT INTO change_log VALUES (1,-5,NULL,'middle',1)")
        .unwrap();
    store.settle(1).unwrap();
    let kind = StreamKind::Source;
    store.hooks = snappy_inputs(&store.root);
    assert!(store.seal(kind, Interval::new(-10, 0), false).unwrap());
    store.hooks = options().hooks;
    let reader = store.db.try_clone().unwrap();
    let held = store.generations.snapshot(&reader, &store.hooks).unwrap();
    let old = read::as_of(&held, &store.root, 1, Interval::ALL, None, &store.hooks).unwrap();
    let inputs = held
        .prepare("SELECT file_id,path FROM segments ORDER BY first_stream")
        .unwrap()
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))
        .unwrap()
        .map(|pair| {
            let (id, path) = pair.unwrap();
            Retirement::select(&store.root, id, &path, kind).unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(inputs.len(), 2);
    for input in &inputs {
        check_codec(&store.db, std::path::Path::new(&input.path), "SNAPPY");
    }
    // Read the immutable inputs, never the mutable overlay. Use a separate
    // staging connection so the paused reader opens its files after the swap.
    let staging = store.db.try_clone().unwrap();
    let snapshot = store.generations.snapshot(&staging, &store.hooks).unwrap();
    snapshot.execute("CREATE TEMP TABLE regroup AS SELECT * FROM read_parquet([?,?],hive_partitioning=false)",
        [&inputs[0].path,&inputs[1].path]).unwrap();
    let mut prepared = PreparedSet::default();
    for (lo, hi) in [(-10, -7), (-7, -3), (-3, 0)] {
        let spec = SegmentSpec {
            kind,
            interval: Interval::new(lo, hi),
            first_stream: StreamId(0),
            last_stream: StreamId(i32::MAX as u32),
            groups: 1,
        };
        prepared.extend(
            stage_sorted(
                &snapshot,
                &store.root,
                spec,
                &format!("SELECT * FROM regroup WHERE event_time>={lo} AND event_time<{hi}"),
                &store.hooks,
                None,
            )
            .unwrap(),
        );
    }
    assert_eq!(prepared.files().len(), 3);
    for file in prepared.files() {
        check_codec(&store.db, &store.root.join(&file.path), "ZSTD");
    }
    let generation = snapshot.generation();
    snapshot.finish().unwrap();
    append(&store.db, 2);
    // Even a byte-identical copy cannot authorize retirement of another
    // inode. Put the selected file back before retrying the same plan.
    let stale_swap = |store: &mut Directory| {
        store
            .generations
            .swap(
                &mut store.db,
                generation,
                &inputs,
                &prepared,
                &store.hooks,
                |_| panic!("stale swap reached the logical update"),
            )
            .unwrap_err()
    };
    let input = &inputs[0].path;
    let saved = parent.path().join("original");
    std::fs::rename(input, &saved).unwrap();
    std::fs::copy(&saved, input).unwrap();
    let err = stale_swap(&mut store);
    assert!(
        err.to_string().contains("retiring segment changed"),
        "{err}"
    );
    std::fs::rename(&saved, input).unwrap();
    check(&store, 2);
    store
        .generations
        .swap(
            &mut store.db,
            generation,
            &inputs,
            &prepared,
            &store.hooks,
            |tx| {
                tx.execute_batch(
                    "DELETE FROM spans WHERE kind='source' AND lo=-10;
                 INSERT INTO spans VALUES ('source',-10,-7,NULL),
                     ('source',-7,-3,NULL),('source',-3,0,NULL)",
                )
                .map_err(crate::series::Error::backend)
            },
        )
        .unwrap();
    // The reader keeps the old files alive. Their existence alone
    // must not permit the same replacement to commit twice.
    let err = stale_swap(&mut store);
    assert!(
        err.to_string().contains("stale segment generation"),
        "{err}"
    );
    assert_eq!(
        super::count(&store.db, "SELECT settled FROM upkeep_state").unwrap(),
        1
    );
    check(&store, 2);
    store.settle(2).unwrap();
    let collect = || {
        store
            .generations
            .collect(&store.db, &store.root, &store.hooks)
            .unwrap()
    };
    assert_eq!(collect(), 0);
    let expected = [
        (-8, Some(12.), None, 1),
        (-5, None, Some("middle".into()), 1),
        (-1, Some(90.), None, 1),
        (0, Some(100.), None, 1),
    ];
    assert_eq!(rows(&held, &old), expected);
    drop(held);
    drop(reader);
    assert_eq!(collect(), 3);
    drop(staging);
    drop(store);
    let reopened = Directory::open(&path, &options()).unwrap();
    check(&reopened, 1);
    check(&reopened, 2);
    let pin = reopened
        .generations
        .snapshot(&reopened.db, &reopened.hooks)
        .unwrap();
    let plan = read::as_of(
        &pin,
        &reopened.root,
        1,
        Interval::ALL,
        None,
        &reopened.hooks,
    )
    .unwrap();
    assert_eq!(rows(&pin, &plan), expected);
    // Both unchanged ranges retain their installed file IDs after the
    // correction replaces only the range containing t=-1.
    for file in &prepared.files()[..2] {
        assert!(reopened.root.join(&file.path).is_file());
    }
    assert!(!reopened.root.join(&prepared.files()[2].path).exists());
}
