//! Keep one sum alive while a second name changes owners. Recompute
//! both from the source values independently of the engine. A retained
//! snapshot protects the first owner until the replacement is visible.

use super::{WAIT, open, options};
use crate::common::fixture::layout10::profile;
use crate::common::fixture::{Builder, activate, numbers_of, put, sums, write};
use crate::engine::layout10_crash::{crash_child, fail_once, run_child};
use escapement::geometry::Window;
use escapement::plan::Plan;
use escapement::series::{Store, StreamId, StreamKind};
use escapement::store::{DuckStore, Hooks, Options};
use escapement::{Engine, Receipt, Snapshot};
use std::collections::BTreeMap;
use std::sync::Arc;

/// With the clock fixed at 20, age 10 seals only the first of the
/// two spans. All outputs in a sealed span share one immutable file.
fn policy(age: Option<i64>) -> Options {
    let mut opts = options(age.is_some());
    opts.storage.partition_interval = 10;
    opts.storage.seal_after = age;
    opts.hooks = Hooks::new(Arc::new(|| 20), Arc::new(|_| Ok(())));
    opts
}

/// Both instances sum the same source but own different output names.
fn plan(width: i64, second: bool) -> Plan {
    let mut p = sums();
    p.templates.get_mut("t").unwrap().window = Window::buckets(0, width).unwrap();
    if second {
        Builder(p)
            .instance("t", "z", &[("p", "z")], &[("x", "src")])
            .build()
    } else {
        p
    }
}

type Points = Vec<(i64, f64)>;

/// All values are small integers so exact equality is intentional.
fn buckets(source: &BTreeMap<i64, f64>, width: i64) -> Points {
    let mut groups = BTreeMap::new();
    for (&t, &v) in source {
        *groups.entry(t.div_euclid(width) * width).or_insert(0.) += v;
    }
    groups.into_iter().collect()
}

/// Compare both live and historical snapshots, including gaps in ownership.
fn check(snapshot: &Snapshot, out: &[(i64, f64)], z: &[(i64, f64)]) {
    assert_eq!(numbers_of(snapshot, "out"), out);
    assert_eq!(numbers_of(snapshot, "z"), z);
}

/// Capture the actual stream owners without using the logical resolver.
/// Keep multiplicities so duplicated keys and rows of retired IDs fail.
fn physical(store: &DuckStore, expected: &[(StreamId, &Points)]) {
    let db = store.connection().unwrap();
    let mut inputs = Vec::new();
    let mut paths = Vec::new();
    for table in db
        .prepare("SELECT native_table FROM spans WHERE native_table IS NOT NULL")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
    {
        let table = table.unwrap();
        assert!(
            table.starts_with("native_")
                && table.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        );
        inputs.push(format!("SELECT stream,event_time,value FROM {table}"));
    }
    for path in db
        .prepare("SELECT path FROM segments")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
    {
        paths.push(
            store
                .path()
                .join(path.unwrap())
                .to_str()
                .unwrap()
                .to_owned(),
        );
        inputs.push("SELECT stream,event_time,value FROM read_parquet(?)".to_owned());
    }
    let actual = db
        .prepare(&format!(
            "{} ORDER BY stream,event_time",
            inputs.join(" UNION ALL ")
        ))
        .unwrap()
        .query_map(duckdb::params_from_iter(paths), |row| {
            Ok((
                row.get::<_, u32>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, f64>(2)?,
            ))
        })
        .unwrap()
        .collect::<duckdb::Result<Vec<_>>>()
        .unwrap();
    let mut want = expected
        .iter()
        .flat_map(|(id, rows)| rows.iter().map(|&(t, v)| (id.0, t, v)))
        .collect::<Vec<_>>();
    want.sort_by_key(|r| (r.0, r.1));
    assert_eq!(actual, want);
}

/// Vary revisions, source corrections, flushes and reopens while forcing
/// both reactivation and a final source takeover in every trace.
fn replay(seed: u64, age: Option<i64>) {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path();
    let opts = policy(age);
    let mut state = seed;
    let mut draw = |n| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 16) % n
    };
    let (mut store, mut engine) = open(path, &opts);
    let mut source = BTreeMap::from([(1, 2.), (7, 3.), (11, 5.), (17, 7.)]);
    write(
        &engine,
        "seed",
        source.iter().map(|(&t, &v)| put("src", t, v)).collect(),
    );
    let mut width = 10;
    activate(&engine, "initial", plan(width, true));
    engine.step().unwrap();
    engine.flush().unwrap();
    let src = store.streams().unwrap().id("src").unwrap();
    let out = store.streams().unwrap().id("out").unwrap();
    assert_eq!(
        engine.status().sealed_files,
        match age {
            None => 0,
            Some(0) => 4,
            _ => 2,
        }
    );
    for cycle in 0..3 {
        let previous = plan(width, true);
        let held = engine.snapshot();
        let original = buckets(&source, width);
        check(&held, &original, &original);
        let retired = store.streams().unwrap().id("z").unwrap();
        let revise_first = draw(2) == 0;
        for pass in 0..2 {
            if (pass == 0) == revise_first {
                let prior = buckets(&source, width);
                width = if width == 10 { 5 } else { 10 };
                let revision = activate(&engine, &format!("remove-{cycle}"), plan(width, false));
                engine.step().unwrap();
                // The continuing output keeps its last built values at
                // activation. The ended name disappears immediately.
                check(
                    &engine.snapshot_applied(revision, WAIT).unwrap(),
                    &prior,
                    &[],
                );
            } else {
                let t = [1, 7, 11, 17][draw(4) as usize];
                let v = 20. + draw(100) as f64;
                source.insert(t, v);
                let key = format!("edit-{cycle}");
                let receipt = write(&engine, &key, vec![put("src", t, v)]);
                engine.step().unwrap();
                assert_eq!(write(&engine, &key, vec![put("src", t, v)]), receipt);
            }
            if draw(2) == 0 {
                engine.flush().unwrap();
            }
        }
        let expected = buckets(&source, width);
        let gap = engine.snapshot();
        check(&gap, &expected, &[]);
        let key = format!("reuse-{cycle}");
        let takeover = cycle == 2;
        let submit = |engine: &Engine| {
            if takeover {
                write(engine, &key, vec![put("z", 13, 99.)])
            } else {
                activate(engine, &key, plan(width, true))
            }
        };
        let receipt = submit(&engine);
        engine.step().unwrap();
        let replacement = if takeover {
            vec![(13, 99.)]
        } else {
            expected.clone()
        };
        let (fresh, kind) = store.streams().unwrap().get("z").unwrap();
        assert!(fresh > retired);
        assert_eq!(
            kind,
            if takeover {
                StreamKind::Source
            } else {
                StreamKind::Derived
            }
        );
        let floor = engine.status().evaluated;
        assert_eq!(engine.prune(floor).unwrap(), held.epoch());
        engine.flush().unwrap();
        check(&held, &original, &original);
        check(&gap, &expected, &[]);
        check(&engine.snapshot(), &expected, &replacement);
        let old = held.epoch();
        drop((gap, held));
        if draw(2) == 0 {
            drop(store);
            engine.close(false).unwrap();
            (store, engine) = open(path, &opts);
            check(&engine.snapshot_at(old).unwrap(), &original, &original);
        }
        assert_eq!(engine.prune(floor).unwrap(), floor);
        engine.flush().unwrap();
        assert!(engine.snapshot_at(old).is_err());
        assert_eq!(store.plan(old).unwrap(), previous);
        assert!(store.streams().unwrap().name(retired).is_none());
        let inputs = source.iter().map(|(&t, &v)| (t, v)).collect();
        let verify = |store: &DuckStore, engine: &Engine| {
            assert_eq!(store.streams().unwrap().id("z"), Some(fresh));
            assert_eq!(store.streams().unwrap().id("out"), Some(out));
            check(&engine.snapshot(), &expected, &replacement);
            physical(
                store,
                &[(src, &inputs), (out, &expected), (fresh, &replacement)],
            );
            assert_eq!(submit(engine), receipt);
            assert_eq!(engine.status().pending(), 0);
        };
        verify(&store, &engine);
        if takeover || draw(2) == 0 {
            drop(store);
            engine.close(false).unwrap();
            (store, engine) = open(path, &opts);
            verify(&store, &engine);
        }
    }
    engine.close(false).unwrap();
}

#[test]
fn revisions_preserve_each_owner_across_retirement() {
    for seed in profile().0 {
        for age in [None, Some(0), Some(10)] {
            eprintln!("lifecycle start seed={seed} age={age:?}");
            replay(seed, age);
            eprintln!("lifecycle passed seed={seed} age={age:?}");
        }
    }
}

/// Durable state immediately before the first retirement turn.
struct Pending {
    first: StreamId,
    second: StreamId,
    receipt: Receipt,
    epoch: u64,
    generation: u64,
}

/// Prune only after a new owner has been sealed beside the obsolete
/// one. Leave the two mixed files for the next manual flush to reclaim.
fn pending(path: &std::path::Path) -> Pending {
    let (store, engine) = open(path, &policy(Some(0)));
    write(
        &engine,
        "input",
        vec![put("src", 1, 3.), put("src", 11, 7.)],
    );
    activate(&engine, "first", plan(10, true));
    engine.step().unwrap();
    engine.flush().unwrap();
    let first = store.streams().unwrap().id("z").unwrap();
    activate(&engine, "end", plan(10, false));
    engine.step().unwrap();
    let receipt = activate(&engine, "reuse", plan(10, true));
    engine.step().unwrap();
    engine.flush().unwrap();
    let second = store.streams().unwrap().id("z").unwrap();
    assert!(second > first);
    let status = engine.status();
    assert_eq!((status.sealed_files, status.retired_files), (4, 0));
    assert_eq!(engine.prune(status.evaluated).unwrap(), status.evaluated);
    engine.close(false).unwrap();
    Pending {
        first,
        second,
        receipt,
        epoch: status.published,
        generation: status.generation,
    }
}

/// A failure before unlink must keep both files. A failure after unlink
/// leaves one or both names absent but still requires the whole batch of
/// cleanup tickets. Retry must finish without installing another generation.
#[test]
fn cleanup_errors_preserve_the_new_owner_and_retry_tickets() {
    for (phase, remaining) in [
        ("gc.before_unlink", 2),
        ("gc.unlinked", 1),
        ("gc.dir_synced", 0),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let Pending {
            first,
            second,
            receipt,
            epoch,
            generation,
        } = pending(dir.path());
        let mut opts = policy(Some(0));
        opts.hooks = Hooks::new(
            Arc::new(|| 20),
            fail_once(phase, std::io::ErrorKind::PermissionDenied),
        );
        let (store, engine) = open(dir.path(), &opts);
        let error = engine.flush().unwrap_err();
        assert!(error.to_string().contains(phase), "{error}");
        let failed = engine.status();
        assert!(failed.upkeep_fault.as_deref().unwrap().contains(phase));
        assert_eq!(failed.retired_files, 2);
        assert_eq!(failed.generation, generation + 2);
        let db = store.connection().unwrap();
        let tickets = || {
            db.prepare("SELECT path FROM retired_segments JOIN staged_segments USING(file_id)")
                .unwrap()
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|row| dir.path().join(row.unwrap()))
                .collect::<Vec<_>>()
        };
        let old = tickets();
        assert_eq!(old.len(), 2);
        assert_eq!(old.iter().filter(|path| path.exists()).count(), remaining);
        assert_eq!(store.streams().unwrap().id("z"), Some(second));
        assert!(store.streams().unwrap().name(first).is_none());
        let expected = vec![(0, 3.), (10, 7.)];
        check(&engine.snapshot(), &expected, &expected);
        engine.flush().unwrap();
        let recovered = engine.status();
        assert!(recovered.upkeep_fault.is_none());
        assert_eq!(recovered.retired_files, 0);
        assert_eq!(
            (recovered.published, recovered.generation),
            (epoch, failed.generation)
        );
        assert!(tickets().is_empty() && old.iter().all(|path| !path.exists()));
        assert_eq!(activate(&engine, "reuse", plan(10, true)), receipt);
        check(&engine.snapshot(), &expected, &expected);
        engine.close(false).unwrap();
    }
}

/// Crash on the first mixed-file swap or during cleanup. After recovery,
/// a second flush must do nothing. A subsequent correction must still
/// reach both live sums without reviving any retired rows.
#[test]
fn interrupted_retirement_keeps_the_reused_name() {
    if let Some((path, hook)) = crash_child() {
        let mut opts = policy(Some(0));
        opts.hooks = Hooks::new(Arc::new(|| 20), hook);
        let (_, engine) = open(&path, &opts);
        engine.flush().unwrap();
        panic!("missed retirement crash point");
    }
    for (phase, committed) in [
        ("swap.before_commit", 0),
        ("swap.committed", 1),
        ("gc.unlinked", 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let Pending {
            first,
            second,
            receipt,
            epoch,
            generation,
        } = pending(path);
        let sentinel = path.join("segments/derived/user.parquet");
        std::fs::write(&sentinel, b"unrelated").unwrap();
        eprintln!(
            "retirement crash phase={phase} receipt={} epoch={epoch} generation={generation}",
            receipt.sequence
        );
        let sources = || {
            super::manifest(path)
                .into_iter()
                .filter(|file| file.0 == "source")
                .collect::<Vec<_>>()
        };
        let original = sources();
        assert_eq!(original.len(), 2);
        run_child(
            "engine::retirement::lifecycle::interrupted_retirement_keeps_the_reused_name",
            path,
            phase,
        );
        for attempt in 0..2 {
            let (store, engine) = open(path, &policy(Some(0)));
            // The first recovery may have zero, one or both committed
            // swaps. Only the explicit flush may finish missing swaps.
            let installed = if attempt == 0 { committed } else { 2 };
            assert_eq!(engine.status().generation, generation + installed);
            assert_eq!(engine.status().published, epoch);
            assert_eq!(std::fs::read(&sentinel).unwrap(), b"unrelated");
            let expected = vec![(0, 3.), (10, 7.)];
            check(&engine.snapshot(), &expected, &expected);
            assert_eq!(activate(&engine, "reuse", plan(10, true)), receipt);
            assert_eq!(store.streams().unwrap().id("z"), Some(second));
            engine.flush().unwrap();
            let status = engine.status();
            assert_eq!(
                (status.published, status.retired_files, status.change_log),
                (epoch, 0, 0)
            );
            assert_eq!(status.generation, generation + 2);
            let catalog = store.streams().unwrap();
            assert!(catalog.name(first).is_none());
            physical(
                &store,
                &[
                    (catalog.id("src").unwrap(), &vec![(1, 3.), (11, 7.)]),
                    (catalog.id("out").unwrap(), &expected),
                    (second, &expected),
                ],
            );
            if attempt == 1 {
                write(&engine, "correct", vec![put("src", 11, 12.)]);
                engine.step().unwrap();
                engine.flush().unwrap();
                let corrected = vec![(0, 3.), (10, 12.)];
                check(&engine.snapshot(), &corrected, &corrected);
            }
            engine.close(false).unwrap();
            drop(store);
            if attempt == 0 {
                assert_eq!(sources(), original);
            }
        }
    }
}
