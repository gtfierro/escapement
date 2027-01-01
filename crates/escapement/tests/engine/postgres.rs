//! PostgreSQL history, ownership and recovery through the engine.

use crate::common::faulty::Faulty;
use crate::common::fixture::{
    Raising, activate, delete, executors, numbers_of, put, sums, text, write,
};
use crate::common::store::{Pg, postgres, schema_name};
use crate::common::{Backend, settings, versions};
use escapement::series::Store;
use escapement::store::{Options, PostgresStore};
use escapement::{Engine, Range, RequestId, Settings};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn open(store: Arc<dyn Store>, settings: Settings) -> Engine {
    Engine::open(store, executors(&Raising::default()), settings).unwrap()
}

#[test]
fn postgres_history_matches_duckdb_and_survives_reopening() {
    let collect = |engine: &Engine| {
        let snapshot = engine.snapshot();
        (
            versions(&snapshot, None, None),
            snapshot.plan_versions(None).unwrap(),
            snapshot.extent(None, Range::ALL).unwrap(),
        )
    };
    let run = |backend: &Backend| {
        let engine = open(backend.store(), settings(true));
        write(
            &engine,
            "seed",
            vec![put("src", 1, 20.), put("src", 3, 30.)],
        );
        activate(&engine, "plan", sums());
        engine.step().unwrap();
        write(&engine, "correct", vec![put("src", 3, 20.)]);
        engine.step().unwrap();
        let deleted = write(
            &engine,
            "delete",
            vec![delete("src", 1), text("src", 6, "offline")],
        );
        engine.step().unwrap();
        (collect(&engine), deleted)
    };
    let expected = run(&Backend::duckdb());
    let mut pg = Backend::postgres();
    assert_eq!(run(&pg), expected);
    pg.reopen();
    let engine = open(pg.store(), settings(true));
    assert_eq!(collect(&engine), expected.0);
    assert_eq!(
        write(
            &engine,
            "delete",
            vec![delete("src", 1), text("src", 6, "offline")]
        ),
        expected.1
    );
    assert!(engine.step().unwrap().is_none());
}

#[test]
fn one_engine_owns_a_postgres_schema() {
    let mut fixture = Pg::new(postgres(), Options::default());
    let engine = open(Arc::new(fixture.store.take().unwrap()), settings(true));
    let err = PostgresStore::open(fixture.server.url(), &fixture.options)
        .err()
        .unwrap();
    assert!(err.to_string().contains("owned by another engine"));
    let separate = Pg::new(fixture.server.clone(), Options::default());
    assert_ne!(separate.schema(), fixture.schema());
    engine.close(false).unwrap();
    PostgresStore::open(fixture.server.url(), &fixture.options).unwrap();
}

/// Layout 9 keeps no stream lifetimes, so it refuses a source retirement
/// at admission and leaves the stream as it was.
#[test]
fn postgres_refuses_source_retirement() {
    let mut fixture = Pg::new(postgres(), Options::default());
    let engine = open(Arc::new(fixture.store.take().unwrap()), settings(true));
    write(&engine, "seed", vec![put("src", 1, 20.)]);
    engine.step().unwrap();
    let id = engine.snapshot().describe(Some(&["src"])).unwrap()[0].id;
    let refused = engine
        .retire(
            RequestId::new("admin", "r"),
            [("src".to_owned(), id)].into(),
        )
        .unwrap_err();
    assert!(refused.to_string().contains("cannot retire"), "{refused}");
    assert_eq!(engine.step().unwrap(), None);
    assert_eq!(numbers_of(&engine.snapshot(), "src"), [(1, 20.)]);
    engine.close(false).unwrap();
}

#[test]
fn a_missing_schema_is_an_error() {
    let server = postgres();
    let url = server.url();
    let separator = if url.contains('?') { '&' } else { '?' };
    let absent = format!("{url}{separator}options=-csearch_path%3D{}", schema_name());
    let err = PostgresStore::open(&absent, &Options::default())
        .err()
        .unwrap();
    assert!(err.to_string().contains("no current schema"));
}

const URL: &str = "ESCAPEMENT_ENGINE_CRASH_POSTGRES";
const SCHEMA: &str = "ESCAPEMENT_ENGINE_CRASH_SCHEMA";
const PHASE: &str = "ESCAPEMENT_ENGINE_CRASH_PHASE";

#[test]
fn crash_worker() {
    let Ok(url) = std::env::var(URL) else { return };
    let options = Options {
        schema: Some(std::env::var(SCHEMA).unwrap()),
        ..Options::default()
    };
    let before = std::env::var(PHASE).unwrap() == "before";
    let store = Arc::new(PostgresStore::open(&url, &options).unwrap());
    let hook = store.clone();
    let faulty = Faulty::with_publisher(store, move |epoch, publication| {
        hook.publish_with(epoch, publication, &mut || {
            if before {
                crate::common::exit_now(73);
            }
            Ok(())
        })?;
        crate::common::exit_now(74);
    });
    open(faulty, settings(true)).step().unwrap();
    panic!("expected exit during publication");
}

#[test]
fn process_exit_before_and_after_commit_recovers_one_complete_epoch() {
    for (phase, code) in [("before", 73), ("after", 74)] {
        let mut fixture = Pg::new(postgres(), Options::default());
        let engine = open(Arc::new(fixture.store.take().unwrap()), settings(true));
        write(
            &engine,
            "seed",
            vec![put("src", 1, 20.), put("src", 3, 30.)],
        );
        activate(&engine, "plan", sums());
        engine.step().unwrap();
        let receipt = write(&engine, "correct", vec![put("src", 3, 20.)]);
        engine.close(false).unwrap();
        let url = fixture.server.url();
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "engine::postgres::crash_worker"])
            .env(URL, url)
            .env(SCHEMA, fixture.schema())
            .env(PHASE, phase)
            .output()
            .unwrap();
        assert_eq!(child.status.code(), Some(code), "{child:?}");
        let deadline = Instant::now() + Duration::from_secs(10);
        let store = loop {
            match PostgresStore::open(url, &fixture.options) {
                Ok(store) => break store,
                Err(e)
                    if Instant::now() < deadline
                        && e.to_string().contains("owned by another engine") =>
                {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("reopen: {e}"),
            }
        };
        let engine = open(Arc::new(store), settings(true));
        assert_eq!(write(&engine, "correct", vec![put("src", 3, 20.)]), receipt);
        // The seed's source epoch, its pass and the build pass came first.
        // The exit came in the correction's source epoch; its pass is the
        // step's either way.
        assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 50.)]);
        if phase == "before" {
            assert_eq!(engine.snapshot().epoch(), 3);
            assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [None]);
        } else {
            assert_eq!(engine.snapshot().epoch(), 4);
            assert_eq!(engine.snapshot().evaluated().unwrap(), 1);
        }
        assert_eq!(engine.step().unwrap(), Some(5));
        assert!(engine.step().unwrap().is_none());
        assert_eq!(engine.epochs_of(&[receipt]).unwrap(), [Some(4)]);
        assert_eq!(numbers_of(&engine.snapshot(), "out"), [(0, 40.)]);
    }
}

#[test]
fn retry_identities_and_payloads_are_bounded() {
    let mut fixture = Pg::new(postgres(), Options::default());
    let s = Settings {
        identities: 4,
        max_pending: 4,
        ..settings(true)
    };
    let mut engine = open(Arc::new(fixture.store.take().unwrap()), s.clone());
    let rows = |i| vec![put("src", i, i as f64)];
    let mut receipts = vec![];
    for i in 0..30 {
        receipts.push(write(&engine, &format!("r{i}"), rows(i)));
        engine.step().unwrap();
        if i == 13 {
            engine.close(false).unwrap();
            engine = open(
                Arc::new(PostgresStore::open(fixture.server.url(), &fixture.options).unwrap()),
                s.clone(),
            );
        }
    }
    for i in 26..30 {
        let receipt = engine
            .write(RequestId::new("probe", format!("r{i}")), vec![], rows(i))
            .unwrap();
        assert_eq!(receipt, receipts[i as usize]);
    }
    for i in [0, 14] {
        assert!(write(&engine, &format!("r{i}"), rows(i)) > receipts[29]);
    }
    engine.step().unwrap();
    let row = fixture
        .client()
        .query_one("SELECT count(*), count(payload) FROM log", &[])
        .unwrap();
    let kept = row.get::<_, i64>(0);
    assert!((4..=6).contains(&kept), "{kept} identities");
    assert_eq!(row.get::<_, i64>(1), 0);
}

#[test]
fn a_postgres_backup_is_refused_and_names_pg_dump() {
    let backend = Backend::postgres();
    let engine = open(backend.store(), settings(true));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("copy.duckdb");
    let refused = engine.backup(&path).unwrap_err();
    assert!(
        matches!(
            refused,
            escapement::Error::Store(escapement::StoreError::Invalid(_))
        ),
        "{refused}"
    );
    assert!(refused.to_string().contains("pg_dump"), "{refused}");
    assert!(!path.exists());
    engine.close(true).unwrap();
}

/// Layout 9 has no activity columns: admission and preview refuse a
/// bounded plan, rather than let the instance run over all of history, and
/// the store keeps the plan it had.
#[test]
fn postgres_refuses_activity_bounds() {
    use crate::common::fixture::Builder;
    use escapement::Error;
    use escapement::geometry::Interval;
    let pg = Backend::postgres();
    let engine = open(pg.store(), settings(true));
    write(&engine, "seed", vec![put("src", 1, 20.)]);
    activate(&engine, "plan", sums());
    engine.step().unwrap();
    let bounded = Builder(sums())
        .active("t", "a", Interval::new(0, 100))
        .build();
    let refused = engine.activate(RequestId::new("admin", "bounded"), bounded.clone(), vec![]);
    assert!(
        matches!(&refused, Err(Error::Refused(why)) if why.contains("activity bounds")),
        "{refused:?}"
    );
    assert!(matches!(engine.preview(&bounded), Err(Error::Refused(_))));
    assert_eq!(engine.snapshot().plan().unwrap(), sums());
}
