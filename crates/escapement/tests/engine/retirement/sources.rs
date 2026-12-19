//! Retiring a source stream: the name leaves the catalog at once, earlier
//! snapshots keep the old identity and readings, a later write starts a new
//! stream, and maintenance reclaims the old rows once retention passes the
//! retirement. A retirement names the identity it means, so a resent or
//! stale request never ends a later stream that reused the name.

use super::{WAIT, open, options, read_manifest};
use crate::common::fixture::{Builder, Raising, activate, executors, numbers_of, put, sums, write};
use crate::common::settings;
use crate::engine::layout10_crash::{crash_child, fail_once, run_child};
use crate::support::memory::MemoryStore;
use escapement::geometry::Interval;
use escapement::plan::Plan;
use escapement::series::{Store, StreamId, StreamKind};
use escapement::store::{DuckStore, Hooks, Options};
use escapement::{Engine, Error, Range, Receipt, RequestId};
use std::collections::BTreeMap;
use std::sync::Arc;

fn retire(engine: &Engine, id: &str, streams: &[(&str, StreamId)]) -> escapement::Result<Receipt> {
    let streams: BTreeMap<String, StreamId> =
        streams.iter().map(|(n, i)| ((*n).to_owned(), *i)).collect();
    engine.retire(RequestId::new("admin", id), streams)
}

/// The ID `describe` reports for `name` at the latest epoch.
fn id_of(engine: &Engine, name: &str) -> StreamId {
    engine.snapshot().describe(Some(&[name])).unwrap()[0].id
}

fn gone(engine: &Engine, name: &str) -> bool {
    matches!(
        engine.snapshot().describe(Some(&[name])),
        Err(Error::NotFound(_))
    )
}

/// With the clock fixed at 20 and age 10, the span `[0, 10)` seals and
/// `[10, 20)` stays native. One stream group puts every source of a span
/// in one shared file.
fn policy(seal: bool) -> Options {
    let mut opts = options(seal);
    opts.storage.partition_interval = 10;
    opts.storage.seal_after = seal.then_some(10);
    opts.hooks = Hooks::new(Arc::new(|| 20), Arc::new(|_| Ok(())));
    opts
}

/// How many rows each stream ID has in the native tables and the sealed
/// files, read without the catalog's name resolution, so rows of an ended
/// lifetime count until they are physically gone.
fn physical(store: &DuckStore) -> BTreeMap<u32, usize> {
    let db = store.connection().unwrap();
    let mut counts = BTreeMap::new();
    let tables: Vec<String> = db
        .prepare("SELECT native_table FROM spans WHERE native_table IS NOT NULL")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap();
    let paths: Vec<String> = db
        .prepare("SELECT path FROM segments")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<duckdb::Result<_>>()
        .unwrap();
    let mut add = |sql: &str, params: Vec<String>| {
        let mut statement = db.prepare(sql).unwrap();
        let rows = statement
            .query_map(duckdb::params_from_iter(params), |r| {
                Ok((r.get::<_, u32>(0)?, r.get::<_, usize>(1)?))
            })
            .unwrap();
        for row in rows {
            let (stream, n) = row.unwrap();
            *counts.entry(stream).or_insert(0) += n;
        }
    };
    for table in tables {
        add(
            &format!("SELECT stream, count(*) FROM {table} GROUP BY stream"),
            Vec::new(),
        );
    }
    for path in paths {
        let path = store.path().join(path).to_str().unwrap().to_owned();
        add(
            "SELECT stream, count(*) FROM read_parquet(?) GROUP BY stream",
            vec![path],
        );
    }
    counts
}

/// The sealed files of each kind, by file identity.
fn files(store: &DuckStore, kind: &str) -> Vec<(String, String, String)> {
    read_manifest(&store.connection().unwrap())
        .into_iter()
        .filter(|file| file.0 == kind)
        .collect()
}

#[test]
fn a_retired_source_leaves_the_catalog_and_earlier_snapshots_keep_it() {
    // Native only, sealed only, and a stream with rows in both places.
    for (seal, times) in [
        (false, &[1, 15][..]),
        (true, &[1, 2][..]),
        (true, &[1, 15][..]),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let opts = policy(seal);
        let (store, engine) = open(path, &opts);
        let rows: Vec<_> = times
            .iter()
            .flat_map(|&t| [put("src", t, 10.), put("keep", t, 20.)])
            .collect();
        write(&engine, "w", rows);
        engine.step().unwrap();
        engine.flush().unwrap();
        if seal {
            // One shared file holds both streams.
            assert_eq!(files(&store, "source").len(), 1);
        }
        let before = engine.snapshot();
        let old = id_of(&engine, "src");
        let keep = id_of(&engine, "keep");
        let sealed_before = files(&store, "source");

        let receipt = retire(&engine, "r", &[("src", old)]).unwrap();
        engine.step().unwrap();
        let epoch = engine.epochs_of(&[receipt]).unwrap()[0].unwrap();
        let after = engine.snapshot();
        assert!(gone(&engine, "src"));
        assert!(numbers_of(&after, "src").is_empty());
        let extents = after.extent(None, Range::ALL).unwrap();
        assert_eq!(
            extents
                .iter()
                .map(|e| e.stream.as_str())
                .collect::<Vec<_>>(),
            ["keep"]
        );
        assert_eq!(numbers_of(&after, "keep").len(), times.len());
        assert_eq!(
            after.changed_since(before.epoch(), None).unwrap()["src"],
            Interval::ALL.into()
        );
        // The retirement touched only the catalog: every file and row is
        // where it was.
        assert_eq!(files(&store, "source"), sealed_before);
        assert_eq!(physical(&store)[&old.0], times.len());
        let note = &engine.epochs(epoch - 1, 1).unwrap()[0];
        assert_eq!(
            note.note.as_ref().unwrap().report["retired"],
            serde_json::json!(["src"])
        );

        // The earlier snapshot still resolves the old ID and its readings.
        assert_eq!(numbers_of(&before, "src").len(), times.len());
        assert_eq!(before.describe(Some(&["src"])).unwrap()[0].id, old);

        // The name starts a new, empty stream.
        write(&engine, "again", vec![put("src", 5, 99.)]);
        engine.step().unwrap();
        let fresh = id_of(&engine, "src");
        assert!(fresh > old && fresh != keep);
        assert_eq!(numbers_of(&engine.snapshot(), "src"), [(5, 99.)]);
        assert_eq!(numbers_of(&before, "src").len(), times.len());

        // Reopen: the catalog keeps all three lifetimes.
        let epochs = (before.epoch(), after.epoch());
        drop((before, after, store));
        engine.close(false).unwrap();
        let (store, engine) = open(path, &opts);
        let catalog = store.streams().unwrap();
        assert_eq!(catalog.at(epochs.0).id("src"), Some(old));
        assert_eq!(catalog.at(epochs.1).id("src"), None);
        assert_eq!(catalog.id("src"), Some(fresh));
        let held = engine.snapshot_at(epochs.0).unwrap();
        assert_eq!(numbers_of(&held, "src").len(), times.len());
        assert_eq!(numbers_of(&engine.snapshot(), "src"), [(5, 99.)]);

        // A held snapshot keeps the rows through any amount of maintenance.
        let latest = engine.snapshot().epoch();
        assert_eq!(engine.prune(latest).unwrap(), epochs.0);
        engine.flush().unwrap();
        assert_eq!(physical(&store)[&old.0], times.len());
        assert_eq!(catalog.name(old).as_deref(), Some("src"));

        // Once nothing can read before the retirement, maintenance
        // reclaims every old row and leaves the others byte for byte.
        drop(held);
        // Pruning may stop at the evaluator's cursor, which is past the
        // retirement: that is all reclamation needs.
        assert!(engine.prune(latest).unwrap() >= epochs.1);
        engine.flush().unwrap();
        let rows = physical(&store);
        assert_eq!(rows.get(&old.0), None);
        assert_eq!(rows[&keep.0], times.len());
        assert_eq!(rows[&fresh.0], 1);
        assert_eq!(catalog.name(old), None);
        assert_eq!(catalog.id("src"), Some(fresh));
        assert_eq!(numbers_of(&engine.snapshot(), "keep").len(), times.len());
        if seal {
            // The shared file was rewritten with the survivors only.
            assert_ne!(files(&store, "source"), sealed_before);
        }
        drop(store);
        engine.close(false).unwrap();

        // The allocator never hands the reclaimed ID out again.
        let (store, engine) = open(path, &opts);
        write(&engine, "other", vec![put("other", 1, 1.)]);
        engine.step().unwrap();
        assert!(store.streams().unwrap().id("other").unwrap() > fresh);
        engine.close(false).unwrap();
    }
}

#[test]
fn an_empty_source_can_be_retired() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, engine) = open(dir.path(), &policy(false));
    write(&engine, "w", vec![put("src", 1, 1.)]);
    engine.step().unwrap();
    engine
        .write(
            RequestId::new("probe", "clear"),
            vec![("src".into(), Interval::ALL)],
            Vec::new(),
        )
        .unwrap();
    engine.step().unwrap();
    assert!(numbers_of(&engine.snapshot(), "src").is_empty());
    let old = id_of(&engine, "src");
    retire(&engine, "r", &[("src", old)]).unwrap();
    engine.step().unwrap();
    assert!(gone(&engine, "src"));
    engine.close(false).unwrap();
}

/// A resent retirement returns its receipt; one sent again after its
/// identity expired, or naming an old ID, is refused once the name has a new
/// stream; and an ID can only be retired once.
#[test]
fn a_stale_retirement_never_ends_a_later_stream() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, engine) = open(dir.path(), &policy(false));
    write(&engine, "w", vec![put("src", 1, 1.)]);
    engine.step().unwrap();
    let old = id_of(&engine, "src");
    let first = retire(&engine, "r", &[("src", old)]).unwrap();
    engine.step().unwrap();
    // Resent while the first is still known: the same receipt, no change.
    assert_eq!(retire(&engine, "r", &[("src", old)]).unwrap(), first);

    // A new stream under the name.
    write(&engine, "w2", vec![put("src", 2, 2.)]);
    engine.step().unwrap();
    let fresh = id_of(&engine, "src");
    assert_ne!(fresh, old);
    assert_eq!(retire(&engine, "r", &[("src", old)]).unwrap(), first);
    assert_eq!(engine.step().unwrap(), None);
    // The same identity with other contents is refused.
    assert!(matches!(
        retire(&engine, "r", &[("src", fresh)]),
        Err(Error::Refused(m)) if m.contains("another payload")
    ));
    // As if the first identity had expired: a new request naming the old
    // ID is refused, and the new stream keeps its reading.
    let stale = retire(&engine, "r-expired", &[("src", old)]);
    assert!(matches!(&stale, Err(Error::Refused(m)) if m.contains(&format!("not stream {old}"))));
    assert_eq!(id_of(&engine, "src"), fresh);
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(2, 2.)]);

    // Unknown names and repeated retirement in one queue are refused.
    assert!(matches!(
        retire(&engine, "nothing", &[("missing", StreamId(99))]),
        Err(Error::Refused(_))
    ));
    retire(&engine, "r2", &[("src", fresh)]).unwrap();
    assert!(matches!(
        retire(&engine, "r3", &[("src", fresh)]),
        Err(Error::Refused(m)) if m.contains("retired")
    ));
    // A put queued behind it recreates the name, but the new stream has no
    // published ID yet, so nothing can retire it before it publishes.
    write(&engine, "w3", vec![put("src", 3, 3.)]);
    assert!(matches!(
        retire(&engine, "r4", &[("src", fresh)]),
        Err(Error::Refused(_))
    ));
    engine.step().unwrap();
    engine.step().unwrap();
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(3, 3.)]);
    assert!(id_of(&engine, "src") > fresh);
    engine.close(false).unwrap();
}

/// Refusals change nothing: an output belongs to its instance, and a bound
/// source belongs to the plan until a plan without the binding is admitted.
#[test]
fn outputs_and_bound_sources_are_refused_until_the_plan_lets_go() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, engine) = open(dir.path(), &policy(false));
    write(&engine, "w", vec![put("src", 1, 20.)]);
    let two = Builder(sums())
        .instance("t", "z", &[("p", "z")], &[("x", "src")])
        .build();
    activate(&engine, "plan", two.clone());
    for _ in 0..3 {
        engine.step().unwrap();
    }
    let snapshot = engine.snapshot();
    let out = id_of(&engine, "out");
    let src = id_of(&engine, "src");
    let refused = retire(&engine, "out", &[("out", out)]).unwrap_err();
    assert!(
        matches!(&refused, Error::Refused(m) if m.contains("output of t/a") && m.contains("change or remove")),
        "{refused}"
    );
    // A request naming several streams is refused whole.
    let refused = retire(&engine, "both", &[("out", out), ("src", src)]).unwrap_err();
    assert!(matches!(refused, Error::Refused(_)));
    let refused = retire(&engine, "src", &[("src", src)]).unwrap_err();
    assert!(
        matches!(&refused, Error::Refused(m) if m.contains("bound by t/")),
        "{refused}"
    );
    let unchanged = engine.snapshot();
    assert_eq!(unchanged.epoch(), snapshot.epoch());
    assert_eq!(unchanged.plan().unwrap(), two);
    assert_eq!(numbers_of(&unchanged, "out"), [(0, 20.)]);
    assert_eq!(numbers_of(&unchanged, "z"), [(0, 20.)]);
    assert_eq!(id_of(&engine, "out"), out);

    // Queue a plan without the source behind the refusal, then the
    // retirement: admission checks the plan in force after the first.
    let unbound = Plan::default();
    activate(&engine, "unbind", unbound);
    retire(&engine, "src-after", &[("src", src)]).unwrap();
    for _ in 0..3 {
        engine.step().unwrap();
    }
    assert!(gone(&engine, "src"));
    assert!(gone(&engine, "out"));
    assert_eq!(numbers_of(&snapshot, "src"), [(1, 20.)]);

    // Binding the name again creates a new, empty source.
    let again = activate(&engine, "rebind", sums());
    for _ in 0..3 {
        engine.step().unwrap();
    }
    let rebound = engine.snapshot_applied(again, WAIT).unwrap();
    let new_src = rebound.describe(Some(&["src"])).unwrap()[0].id;
    assert!(new_src > src);
    assert!(numbers_of(&engine.snapshot(), "out").is_empty());
    engine.close(false).unwrap();
}

/// Writes admitted before the retirement publish under the old identity,
/// in epochs of their own; a put admitted after it creates the new stream.
#[test]
fn admitted_writes_order_around_the_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, engine) = open(dir.path(), &policy(false));
    write(&engine, "seed", vec![put("src", 1, 1.)]);
    engine.step().unwrap();
    let old = id_of(&engine, "src");
    let before = write(&engine, "before", vec![put("src", 2, 2.)]);
    let retirement = retire(&engine, "r", &[("src", old)]).unwrap();
    let after = write(&engine, "after", vec![put("src", 3, 3.)]);
    while engine.step().unwrap().is_some() {}
    let epochs = engine.epochs_of(&[before, retirement, after]).unwrap();
    let [Some(a), Some(b), Some(c)] = epochs[..] else {
        panic!("unapplied {epochs:?}");
    };
    assert!(a < b && b < c, "{epochs:?}");
    let last_old = engine.snapshot_at(b - 1).unwrap();
    assert_eq!(numbers_of(&last_old, "src"), [(1, 1.), (2, 2.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(3, 3.)]);
    engine.close(false).unwrap();
}

/// Many writers against one retirement, with threads. Every write's rows
/// land wholly before the retirement, under the old ID, or wholly after it,
/// under the new one, by the order the requests were admitted.
#[test]
fn concurrent_writers_split_cleanly_at_the_retirement() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(DuckStore::open(dir.path(), &options(false)).unwrap());
    let engine = Arc::new(
        Engine::open(
            store.clone(),
            executors(&Raising::default()),
            settings(false),
        )
        .unwrap(),
    );
    let seed = write(&engine, "seed", vec![put("src", 0, 0.)]);
    engine.snapshot_applied(seed, WAIT).unwrap();
    let old = id_of(&engine, "src");
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let engine = Arc::clone(&engine);
            std::thread::spawn(move || {
                (1..=50)
                    .map(|i| {
                        let t = w * 1000 + i;
                        (
                            t,
                            write(&engine, &format!("w{t}"), vec![put("src", t, t as f64)]),
                        )
                    })
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let retirement = retire(&engine, "r", &[("src", old)]).unwrap();
    let written: Vec<(i64, Receipt)> = writers
        .into_iter()
        .flat_map(|h| h.join().unwrap())
        .collect();
    let last = written
        .iter()
        .map(|(_, r)| *r)
        .max()
        .unwrap()
        .max(retirement);
    let done = engine.snapshot_applied(last, WAIT).unwrap();
    let retired_at = engine.epochs_of(&[retirement]).unwrap()[0].unwrap();
    let old_rows: BTreeMap<i64, f64> =
        numbers_of(&engine.snapshot_at(retired_at - 1).unwrap(), "src")
            .into_iter()
            .collect();
    let new_rows: BTreeMap<i64, f64> = numbers_of(&done, "src").into_iter().collect();
    for (t, receipt) in &written {
        let earlier = receipt.sequence < retirement.sequence;
        assert_eq!(old_rows.contains_key(t), earlier, "write at {t}");
        assert_eq!(new_rows.contains_key(t), !earlier, "write at {t}");
    }
    assert!(old_rows.contains_key(&0) && !new_rows.contains_key(&0));
    drop(done);
    Arc::try_unwrap(engine).ok().unwrap().close(true).unwrap();
}

/// The reference store agrees with DuckDB on identity, snapshots and
/// refusals.
#[test]
fn the_memory_store_retires_sources_too() {
    let store: Arc<dyn Store> = Arc::new(MemoryStore::new());
    let engine = Engine::open(
        store.clone(),
        executors(&Raising::default()),
        settings(true),
    )
    .unwrap();
    write(&engine, "w", vec![put("src", 1, 1.), put("keep", 1, 2.)]);
    engine.step().unwrap();
    let before = engine.snapshot();
    let old = id_of(&engine, "src");
    retire(&engine, "r", &[("src", old)]).unwrap();
    engine.step().unwrap();
    assert!(gone(&engine, "src"));
    assert_eq!(numbers_of(&before, "src"), [(1, 1.)]);
    assert_eq!(numbers_of(&engine.snapshot(), "keep"), [(1, 2.)]);
    write(&engine, "w2", vec![put("src", 2, 3.)]);
    engine.step().unwrap();
    assert!(id_of(&engine, "src") > old);
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(2, 3.)]);
    assert!(retire(&engine, "stale", &[("src", old)]).is_err());
    assert_eq!(
        store.streams().unwrap().get("src").map(|(_, kind)| kind),
        Some(StreamKind::Source)
    );
    engine.close(false).unwrap();
}

/// An admitted retirement survives a process exit before and after its
/// epoch commits; a failed reclamation step is retried by the next flush.
#[test]
fn an_interrupted_retirement_recovers() {
    if let Some((path, hook)) = crash_child() {
        let mut opts = policy(true);
        opts.hooks = Hooks::new(Arc::new(|| 20), hook);
        let (_, engine) = open(&path, &opts);
        engine.step().unwrap();
        panic!("missed retirement crash point");
    }
    for (phase, applied) in [
        ("publish.before_commit", false),
        ("publish.committed", true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path();
        let opts = policy(true);
        let (old, keep) = {
            let (_store, engine) = open(path, &opts);
            write(&engine, "w", vec![put("src", 1, 1.), put("keep", 1, 2.)]);
            engine.step().unwrap();
            engine.flush().unwrap();
            let old = id_of(&engine, "src");
            let keep = id_of(&engine, "keep");
            retire(&engine, "r", &[("src", old)]).unwrap();
            engine.close(false).unwrap();
            (old, keep)
        };
        run_child(
            "engine::retirement::sources::an_interrupted_retirement_recovers",
            path,
            phase,
        );
        let (store, engine) = open(path, &opts);
        assert_eq!(gone(&engine, "src"), applied, "{phase}");
        // The receipt is durable either way; stepping applies it once.
        engine.step().unwrap();
        assert!(gone(&engine, "src"));
        assert_eq!(engine.step().unwrap(), None);
        assert!(retire(&engine, "again", &[("src", old)]).is_err());
        assert_eq!(numbers_of(&engine.snapshot(), "keep"), [(1, 2.)]);
        drop(store);
        engine.close(false).unwrap();

        // Fail the first rewrite of the shared file: the retry finds the
        // original routing and survivors.
        let mut retry = opts.clone();
        retry.hooks = Hooks::new(
            Arc::new(|| 20),
            fail_once("stage.written", std::io::ErrorKind::StorageFull),
        );
        let (store, engine) = open(path, &retry);
        engine.prune(engine.snapshot().epoch()).unwrap();
        assert!(engine.flush().is_err());
        assert_eq!(physical(&store)[&old.0], 1);
        engine.flush().unwrap();
        let rows = physical(&store);
        assert_eq!(rows.get(&old.0), None);
        assert_eq!(rows[&keep.0], 1);
        assert_eq!(numbers_of(&engine.snapshot(), "keep"), [(1, 2.)]);
        drop(store);
        engine.close(false).unwrap();
    }
}

/// A retirement names at least one stream.
#[test]
fn an_empty_retirement_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, engine) = open(dir.path(), &policy(false));
    assert!(matches!(
        retire(&engine, "empty", &[]),
        Err(Error::Refused(_))
    ));
    engine.close(false).unwrap();
}

/// What the oracle knows about one name: its current ID, if it has a
/// stream, and that stream's readings.
type Model = BTreeMap<&'static str, (Option<StreamId>, BTreeMap<i64, f64>)>;

/// The readings the oracle expects each name to show at a snapshot.
fn expect(engine_snapshot: &escapement::Snapshot, model: &Model) {
    for (name, (_, rows)) in model {
        let want: Vec<(i64, f64)> = rows.iter().map(|(&t, &v)| (t, v)).collect();
        assert_eq!(numbers_of(engine_snapshot, name), want, "{name}");
    }
}

/// A seeded law: random writes, retirements, resent and stale retirements,
/// flushes, prunes and reopens over three names and both storage places.
/// Current reads match the oracle, held snapshots keep the oracle's view
/// at their epoch, stale requests never change anything, and once retention
/// passes a retirement no row of the old ID remains on disk while every
/// current row does.
#[test]
fn retirement_law() {
    let (range, steps) = crate::common::fixture::layout10::profile();
    let seeds = range.start..range.end.max(range.start + 6);
    for seed in seeds {
        for seal in [false, true] {
            retirement_trace(seed, seal, steps.max(40));
        }
    }
}

fn retirement_trace(seed: u64, seal: bool, steps: usize) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let opts = policy(seal);
    let mut state = seed.wrapping_add(0x9e37_79b9);
    let mut draw = move |n: u64| {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (state >> 33) % n
    };
    let names = ["a", "b", "c"];
    let mut model: Model = names
        .iter()
        .map(|n| (*n, (None, BTreeMap::new())))
        .collect();
    let (mut store, mut engine) = open(path, &opts);
    // Held snapshots with the oracle's view at their epoch.
    let mut held: Vec<(escapement::Snapshot, Model)> = Vec::new();
    // Retirements already applied, to resend.
    let mut done: Vec<(String, StreamId, Receipt)> = Vec::new();
    // Old IDs and the epoch that ended each.
    let mut ended: Vec<(StreamId, u64)> = Vec::new();
    for step in 0..steps {
        let name = names[draw(3) as usize];
        match draw(10) {
            0..=4 => {
                let rows: Vec<_> = (0..1 + draw(3))
                    .map(|_| (draw(20) as i64, draw(50) as f64))
                    .collect();
                let receipt = write(
                    &engine,
                    &format!("w{step}"),
                    rows.iter().map(|&(t, v)| put(name, t, v)).collect(),
                );
                while engine.step().unwrap().is_some() {}
                assert!(engine.epochs_of(&[receipt]).unwrap()[0].is_some());
                let entry = model.get_mut(name).unwrap();
                entry.1.extend(rows);
                entry.0 = Some(id_of(&engine, name));
            }
            5 | 6 => {
                let entry = model.get_mut(name).unwrap();
                let Some(id) = entry.0 else {
                    // Nothing published under the name: refused.
                    assert!(
                        retire(&engine, &format!("r{step}"), &[(name, StreamId(999))]).is_err()
                    );
                    continue;
                };
                let receipt = retire(&engine, &format!("r{step}"), &[(name, id)]).unwrap();
                while engine.step().unwrap().is_some() {}
                let at = engine.epochs_of(&[receipt]).unwrap()[0].unwrap();
                ended.push((id, at));
                done.push((format!("r{step}"), id, receipt));
                *entry = (None, BTreeMap::new());
                assert!(gone(&engine, name));
            }
            7 => {
                // Resend an applied retirement: its receipt, no change. A new
                // request for the same old ID is refused.
                if let Some((key, id, receipt)) = done.get(draw(done.len().max(1) as u64) as usize)
                {
                    let old_name = store.streams().unwrap().name(*id);
                    let target = old_name.as_deref().unwrap_or("a").to_owned();
                    let epoch = engine.snapshot().epoch();
                    if old_name.is_some() {
                        assert_eq!(retire(&engine, key, &[(&target, *id)]).unwrap(), *receipt);
                    }
                    assert!(retire(&engine, &format!("stale{step}"), &[(&target, *id)]).is_err());
                    assert_eq!(engine.step().unwrap(), None);
                    assert_eq!(engine.snapshot().epoch(), epoch);
                }
            }
            8 => {
                if draw(2) == 0 {
                    held.push((engine.snapshot(), model.clone()));
                } else if !held.is_empty() {
                    held.remove(draw(held.len() as u64) as usize);
                }
                engine.flush().unwrap();
            }
            _ => {
                if draw(3) == 0 {
                    held.clear();
                    drop(store);
                    engine.close(false).unwrap();
                    (store, engine) = open(path, &opts);
                } else {
                    let floor = engine.status().evaluated;
                    engine.prune(floor).unwrap();
                    engine.flush().unwrap();
                }
            }
        }
        expect(&engine.snapshot(), &model);
        for (snapshot, view) in &held {
            expect(snapshot, view);
        }
    }
    // Release everything and reclaim: no ended ID keeps a row or a name,
    // and the current rows are all there.
    held.clear();
    let floor = engine.status().evaluated;
    engine.prune(floor).unwrap();
    engine.flush().unwrap();
    let rows = physical(&store);
    let catalog = store.streams().unwrap();
    let retention = engine.status().retention;
    for (id, at) in &ended {
        if *at <= retention {
            assert_eq!(rows.get(&id.0), None, "seed {seed}: rows of retired {id}");
            assert_eq!(catalog.name(*id), None, "seed {seed}: name of retired {id}");
        }
    }
    for (name, (id, readings)) in &model {
        if let Some(id) = id {
            // Deletes never happen here, so every distinct key is one row.
            assert_eq!(
                rows.get(&id.0).copied().unwrap_or(0),
                readings.len(),
                "{name}"
            );
        }
    }
    expect(&engine.snapshot(), &model);
    drop(store);
    engine.close(false).unwrap();
}
