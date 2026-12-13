//! Boundary checks for layout 10 before any catalog or file is created.

use escapement::Interval;
use escapement::store::{DuckStore, Options, PARTITION_ORIGIN, StoragePolicy};

#[test]
fn spans_tile_both_sides_of_the_origin_and_clip_only_at_time_limits() {
    let policy = StoragePolicy {
        partition_interval: 7,
        ..Default::default()
    };
    let b = PARTITION_ORIGIN;
    assert_eq!(policy.span(b - 1).unwrap(), Interval::new(b - 7, b));
    assert_eq!(policy.span(b).unwrap(), Interval::new(b, b + 7));
    for t in [i64::MIN + 1, -77, -1, 0, b - 8, b + 12, i64::MAX - 1] {
        let span = policy.span(t).unwrap();
        assert!(span.contains(t));
        if span.end != i64::MAX {
            assert_eq!(span.end, policy.span(span.end).unwrap().start);
        }
    }
    assert!(policy.span(i64::MIN).is_err());
    assert!(policy.span(i64::MAX).is_err());
}

#[test]
fn sealing_is_independent_of_span_width() {
    let span = Interval::new(-5, 5);
    let mut policy = StoragePolicy {
        seal_after: Some(10),
        ..Default::default()
    };
    assert!(!policy.can_seal(span, 14, true));
    assert!(policy.can_seal(span, 15, false));
    assert!(!policy.can_seal(Interval::new(0, i64::MAX), i64::MAX - 1, true));
    policy.seal_after = Some(0);
    assert!(!policy.can_seal(span, 4, false));
    assert!(policy.can_seal(span, 4, true));
    assert!(policy.can_seal(span, 5, false));
    assert!(!policy.can_seal(span, -6, true));
    policy.seal_after = None;
    assert!(!policy.can_seal(span, 1000, true));
}

#[test]
fn invalid_settings_cannot_create_a_store() {
    let parent = tempfile::tempdir().unwrap();
    let target = parent.path().join("store");
    for storage in [
        StoragePolicy {
            partition_interval: 0,
            ..Default::default()
        },
        StoragePolicy {
            stream_groups: 0,
            ..Default::default()
        },
        StoragePolicy {
            seal_after: Some(-1),
            ..Default::default()
        },
        StoragePolicy {
            change_log_rows: 0,
            ..Default::default()
        },
        StoragePolicy {
            settlement_rows: 0,
            ..Default::default()
        },
        StoragePolicy {
            settlement_rows: 1 << 63,
            ..Default::default()
        },
    ] {
        let options = Options {
            storage,
            ..Default::default()
        };
        assert!(DuckStore::open(&target, &options).is_err());
        assert!(!target.exists());
    }
}

#[cfg(not(feature = "postgres"))]
#[test]
fn duckdb_build_refuses_postgres_urls() {
    for url in ["postgres://localhost/db", "postgresql://localhost/db"] {
        let error = escapement::store::open(url, &Options::default())
            .err()
            .unwrap();
        assert!(error.to_string().contains("no PostgreSQL support"));
    }
}
