//! Opt-in Linux tests of DuckDB's own file-error paths. The interposer
//! runs only in a disposable subprocess. It acts on one armed file in
//! that subprocess's store. The verifier never loads it.

use super::{
    Datum, DuckStore, Hooks, Interval, Options, Oracle, StreamKind, Upkeep, Write, check,
    crash_child, options, publish,
};
use crate::engine::layout10_crash::run_child_with;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// An epoch of 20,000 corrections spans two sealed groups, either of
/// which is larger than the settlement budget. Only one swap is legal.
fn constrained() -> Options {
    let mut opts = options();
    opts.memory_limit = Some(128 << 20);
    opts.storage.settlement_rows = 100;
    opts
}

/// Only arm the second COPY or the WAL sync in the replacement commit.
/// Crash before clean close, even if DuckDB successfully reports an error.
fn fault(path: &Path, phase: &str) -> ! {
    let space = phase == "full";
    let arm = path.join(if space { "arm.part" } else { "arm.wal" });
    let marker = arm.clone();
    let stages = AtomicUsize::new(0);
    let mut opts = constrained();
    opts.hooks = Hooks::new(
        Arc::new(|| 1),
        Arc::new(move |event| {
            let second = event == "stage.registered" && stages.fetch_add(1, Ordering::Relaxed) == 1;
            if (space && second) || (!space && event == "swap.before_commit") {
                std::fs::File::create_new(&marker)?;
            }
            Ok(())
        }),
    );
    let store = DuckStore::open(path, &opts).unwrap();
    let error = store.maintain_once(2, true).expect_err("fault missed");
    assert!(!arm.exists());
    eprintln!("{phase} returned {error}");
    if space {
        assert!(error.to_string().contains("No space left on device"));
    } else {
        assert_eq!(phase, "sync-error");
        assert!(error.to_string().contains("fsync failed"));
    }
    crate::common::exit_now(79);
}

/// Return errors from a Parquet write and a WAL sync, then terminate
/// immediately after a successful sync. Each restart must pick one
/// complete generation with a matching log and settled epoch.
#[test]
#[ignore = "Linux fault probe requires cc, /proc/self/fd and /dev/full"]
fn recover_file_errors() {
    if let Some((path, _)) = crash_child() {
        fault(
            &path,
            &std::env::var("ESCAPEMENT_TEST_LAYOUT10_CRASH_PHASE").unwrap(),
        );
    }
    let tmp = tempfile::tempdir().unwrap();
    let library = tmp.path().join("fault.so");
    assert!(
        Command::new("cc")
            .args(["-shared", "-fPIC", "-O2", "-o"])
            .arg(&library)
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/store/layout10/durability/fault.c"
            ))
            .status()
            .unwrap()
            .success()
    );
    for phase in ["full", "sync-error", "synced"] {
        let root = tmp.path().canonicalize().unwrap().join(phase);
        let store = DuckStore::open(&root, &constrained()).unwrap();
        let mut oracle = Oracle::default();
        let batch = |value| {
            (-110_000..-90_000)
                .map(|t| Write::Put(t, Datum::Number(value)))
                .collect::<Vec<_>>()
        };
        publish(&store, &mut oracle, 1, &batch(1.));
        store.settle(1).unwrap();
        for lo in [-200_000, -100_000] {
            assert!(
                store
                    .seal(StreamKind::Source, Interval::new(lo, lo + 100_000), false)
                    .unwrap()
            );
        }
        let v = store.physical().unwrap().generation;
        publish(&store, &mut oracle, 2, &batch(2.));
        drop(store);
        run_child_with(
            "store::layout10::durability::io::recover_file_errors",
            &root,
            phase,
            |child| {
                // The child is a new test harness and must also opt in.
                child
                    .arg("--ignored")
                    .env("LD_PRELOAD", &library)
                    .env("LC_ALL", "C");
                child.env_remove("ESCAPEMENT_TEST_EXIT_ON_SYNC");
                if phase == "synced" {
                    child.env("ESCAPEMENT_TEST_EXIT_ON_SYNC", "1");
                }
            },
        );
        for _ in 0..2 {
            let store = DuckStore::open(&root, &constrained()).unwrap();
            let status = store.physical().unwrap();
            let committed = phase == "synced";
            assert_eq!(status.settled, if committed { 2 } else { 1 }, "{phase}");
            assert_eq!(status.generation, v + u64::from(committed));
            assert_eq!(store.backlog().0, if committed { 0 } else { 20_000 });
            assert_eq!(root.join("staging").read_dir().unwrap().count(), 0);
            assert_eq!(root.join("segments/sources").read_dir().unwrap().count(), 2);
            check(&store, &oracle, 1);
            check(&store, &oracle, 2);
        }
        let store = DuckStore::open(&root, &constrained()).unwrap();
        assert_eq!(store.settle(2).unwrap(), v + 1);
        publish(
            &store,
            &mut oracle,
            3,
            &[Write::Put(-99_999, Datum::Number(3.))],
        );
        assert_eq!(store.settle(3).unwrap(), v + 2);
        drop(store);
        let store = DuckStore::open(&root, &constrained()).unwrap();
        check(&store, &oracle, 3);
    }
}
