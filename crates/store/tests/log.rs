//! Appends and publications at once: appends go through a connection of
//! their own, so they run while an epoch publishes, and the two never
//! conflict. Every request is applied once, in order, by one epoch.

#![cfg(feature = "postgres")]

mod common;

use common::{Duck, Pg, postgres};
use escapement_series::contract::Fixture;
use escapement_series::{Changes, Entry, Publication, Request, RequestId, Sequence, Store};
use escapement_store::Options;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

const REQUESTS: u64 = 300;
const KEEP: u64 = 50;

fn entry(i: u64) -> Entry {
    Entry {
        id: RequestId::new(format!("writer{}", i % 3), format!("r{i}")),
        digest: format!("d{i}"),
        request: Request::Retry(BTreeSet::new()),
    }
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
                store.append(&batch, &[], KEEP).unwrap();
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
    let ids: Vec<RequestId> = (0..REQUESTS).map(|i| entry(i).id).collect();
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

#[test]
fn postgres_appends_while_publishing() {
    let fixture = Pg::new(postgres(), Options::default());
    concurrently(fixture.store());
}
