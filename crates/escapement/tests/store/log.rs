//! Appends and publications at once: appends go through a connection of
//! their own, so they run while an epoch publishes, and the two never
//! conflict. Every request is applied once, in order, by one epoch.

use crate::common::store::{Duck, all_versions, streams};
#[cfg(feature = "postgres")]
use crate::common::store::{Pg, postgres};
use crate::support::contract::Fixture;
use escapement::geometry::Interval;
use escapement::plan::sha256_hex;
use escapement::series::view::apply_and_publish;
use escapement::series::{
    Changes, Entry, Op, Publication, Request, RequestId, Row, Sequence, Store, StreamId, Value,
};
#[cfg(feature = "postgres")]
use escapement::store::PostgresStore;
use escapement::store::{DuckStore, LAYOUT, Options};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

const REQUESTS: u64 = 300;
const KEEP: u64 = 50;
const PRECISE: f64 = f64::from_bits(0x47e2_ced3_1fff_ffff);

fn new_write() -> Entry {
    Entry::new(RequestId::new("writer", "arrow"), write_request()).unwrap()
}

fn write_request() -> Request {
    Request::Write {
        deletes: vec![("s".into(), Interval::ALL)],
        rows: vec![
            Row {
                stream: "s".into(),
                time: 1_704_488_271_000_000_000,
                value: Some(Value::Number(PRECISE)),
            },
            Row {
                stream: "s".into(),
                time: 2,
                value: Some(Value::Number(-0.0)),
            },
            Row {
                stream: "s".into(),
                time: 1,
                value: Some(Value::Text("fault · offline".into())),
            },
            Row {
                stream: "s".into(),
                time: 1,
                value: None,
            },
        ],
    }
}

fn check_stored_payloads(entries: &[Entry], stored: &[(String, Vec<u8>)]) {
    assert_eq!(stored.len(), entries.len());
    for (entry, (digest, payload)) in entries.iter().zip(stored) {
        assert_eq!(payload, entry.payload());
        assert_eq!(digest, &sha256_hex(payload));
    }
}

fn queue_requests(store: &dyn Store) -> [Entry; 2] {
    apply_and_publish(
        store,
        &streams(1),
        &[Op::Put {
            stream: StreamId(0),
            time: 1,
            value: Value::Number(4.0),
        }],
    )
    .unwrap();
    let entries = [new_write(), entry(2)];
    store.append(&entries, &[], &[], KEEP).unwrap();
    entries
}

fn replay_and_clear(store: &dyn Store) {
    assert_eq!(store.published().unwrap(), 1);
    let versions = all_versions(store);
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].value, Value::Number(4.0));
    let write = new_write();
    let control = entry(2);
    let pending = store.pending(0, 2).unwrap();
    assert_eq!(
        pending,
        [(1, write.request().clone()), (2, control.request().clone())]
    );
    let Request::Write { rows, .. } = &pending[0].1 else {
        panic!("expected an Arrow write");
    };
    assert!(
        rows[1]
            .value
            .as_ref()
            .unwrap()
            .same_bits(&Value::Number(-0.0))
    );

    store
        .publish(2, &Publication::new(&[], &Changes::new(1)).through(2))
        .unwrap();
    assert!(store.pending(0, 2).unwrap().is_empty());
    // Receipt lookup still works after publication clears the payloads.
    assert_eq!(
        store
            .identities(&[write.id().clone(), control.id().clone()])
            .unwrap(),
        [
            Some((1, write.digest().to_owned())),
            Some((2, control.digest().to_owned()))
        ]
    );
}

#[test]
fn duckdb_replays_pending_requests_after_restart() {
    let mut fixture = Duck::new();
    let entries = queue_requests(fixture.store());
    {
        let conn = fixture.duck().connection().unwrap();
        let mut query = conn
            .prepare("SELECT digest, payload FROM log ORDER BY seq")
            .unwrap();
        let stored = query
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<duckdb::Result<Vec<_>>>()
            .unwrap();
        check_stored_payloads(&entries, &stored);
    }
    fixture.reopen();
    assert_eq!(
        fixture
            .duck()
            .connection()
            .unwrap()
            .query_row("SELECT layout FROM store_state", [], |row| row
                .get::<_, i32>(0))
            .unwrap(),
        LAYOUT
    );
    // The reopened store reports the layout it recorded and opening checked.
    assert_eq!(fixture.store().layout(), Some(LAYOUT));
    replay_and_clear(fixture.store());
}

/// What turns a new store back into layout 8's shape: the columns layout 9
/// added are dropped and the layout set back.
const TO_LAYOUT_8: &str = "ALTER TABLE maintenance DROP COLUMN frontier;
     ALTER TABLE store_state DROP COLUMN evaluated;
     ALTER TABLE epochs DROP COLUMN evaluated;
     UPDATE store_state SET layout = 8;";

/// The refusal names the layout found and the layout read, and says the
/// build does not upgrade.
fn check_refusal(error: escapement::series::Error, expected: i32) {
    let message = error.to_string();
    for part in [
        "layout 8",
        &format!("layout {expected} only"),
        "does not upgrade",
    ] {
        assert!(message.contains(part), "{message:?} does not say {part:?}");
    }
}

#[test]
fn duckdb_refuses_a_layout_8_store() {
    let mut fixture = Duck::new();
    apply_and_publish(fixture.store(), &[], &[]).unwrap();
    fixture.store = None;
    let conn = duckdb::Connection::open(fixture.path.join("catalog.duckdb")).unwrap();
    conn.execute_batch(TO_LAYOUT_8).unwrap();
    drop(conn);
    match DuckStore::open(&fixture.path, &Options::default()) {
        Ok(_) => panic!("a layout-8 store was opened"),
        Err(e) => check_refusal(e, LAYOUT),
    }
    // Refused, not changed: still layout 8.
    let conn = duckdb::Connection::open(fixture.path.join("catalog.duckdb")).unwrap();
    let layout: i32 = conn
        .query_row("SELECT layout FROM store_state", [], |r| r.get(0))
        .unwrap();
    assert_eq!(layout, 8);
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_refuses_a_layout_8_store() {
    let mut fixture = Pg::new(postgres(), Options::default());
    apply_and_publish(fixture.store(), &[], &[]).unwrap();
    fixture.store = None;
    let mut client = fixture.client();
    client.batch_execute(TO_LAYOUT_8).unwrap();
    match PostgresStore::open(fixture.server.url(), &fixture.options) {
        Ok(_) => panic!("a layout-8 store was opened"),
        Err(e) => check_refusal(e, escapement::store::POSTGRES_LAYOUT),
    }
    let layout: i32 = client
        .query_one("SELECT layout FROM store_state", &[])
        .unwrap()
        .get(0);
    assert_eq!(layout, 8);
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_replays_pending_requests_after_restart() {
    let mut fixture = Pg::new(postgres(), Options::default());
    let entries = queue_requests(fixture.store());
    let mut conn = fixture.client();
    let stored: Vec<_> = conn
        .query("SELECT digest, payload FROM log ORDER BY seq", &[])
        .unwrap()
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    check_stored_payloads(&entries, &stored);
    fixture.reopen();
    assert_eq!(
        conn.query_one("SELECT layout FROM store_state", &[])
            .unwrap()
            .get::<_, i32>(0),
        escapement::store::POSTGRES_LAYOUT
    );
    replay_and_clear(fixture.store());
}

fn entry(i: u64) -> Entry {
    // Exercise both payload formats while appends and publications overlap.
    let request = if i.is_multiple_of(2) {
        Request::Retry(BTreeSet::new())
    } else {
        write_request()
    };
    Entry::new(
        RequestId::new(format!("writer{}", i % 3), format!("r{i}")),
        request,
    )
    .unwrap()
}

fn concurrently(store: &dyn Store) {
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let mut next = 0;
            while next < REQUESTS {
                let batch: Vec<Entry> = (next..(next + 1 + next % 4).min(REQUESTS))
                    .map(entry)
                    .collect();
                next += batch.len() as u64;
                store.append(&batch, &[], &[], KEEP).unwrap();
            }
            done.store(true, Ordering::Release);
        });
        loop {
            let finished = done.load(Ordering::Acquire);
            let applied = store.applied().unwrap();
            let pending = store.pending(applied, 7).unwrap();
            let epoch = store.published().unwrap() + 1;
            let changes = Changes::new(epoch - 1);
            let mut publication = Publication::new(&[], &changes);
            if let Some((last, _)) = pending.last() {
                publication = publication.through(*last);
            }
            store.publish(epoch, &publication).unwrap();
            if finished && store.applied().unwrap() == REQUESTS {
                break;
            }
        }
    });
    assert_eq!(store.accepted().unwrap(), REQUESTS);
    assert!(store.pending(0, usize::MAX).unwrap().is_empty());
    // The epochs' requests run without a gap or an overlap from 1.
    let mut next: Sequence = 1;
    for record in store.epochs(0, usize::MAX).unwrap() {
        if let Some((first, last)) = record.requests {
            assert_eq!(first, next, "epoch {}", record.epoch);
            assert!(last - first < 7);
            next = last + 1;
        }
    }
    assert_eq!(next, REQUESTS + 1);
    let all: Vec<Sequence> = (1..=REQUESTS).collect();
    assert!(store.epochs_of(&all).unwrap().iter().all(Option::is_some));
    // The last `KEEP` identities are kept, and those forgotten are applied
    // ones more than `KEEP` back.
    let ids: Vec<RequestId> = (0..REQUESTS).map(|i| entry(i).id().clone()).collect();
    let held = store.identities(&ids).unwrap();
    for (i, h) in held.iter().enumerate() {
        let sequence = i as u64 + 1;
        if REQUESTS - sequence < KEEP {
            assert_eq!(h.as_ref().map(|(s, _)| *s), Some(sequence));
        }
    }
}

#[test]
fn duckdb_appends_while_publishing() {
    let fixture = Duck::new();
    concurrently(fixture.store());
}

#[cfg(feature = "postgres")]
#[test]
fn postgres_appends_while_publishing() {
    let fixture = Pg::new(postgres(), Options::default());
    concurrently(fixture.store());
}
