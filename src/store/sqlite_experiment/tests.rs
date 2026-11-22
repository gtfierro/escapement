use super::*;
use std::{
    io::{self, BufRead, BufReader, Write},
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
};

const WORKER_PATH: &str = "ESCAPEMENT_SQLITE_EXPERIMENT_DB";
const WORKER_MODE: &str = "ESCAPEMENT_SQLITE_EXPERIMENT_MODE";
const PROTOCOL_PREFIX: &str = "sqlite-experiment:";
const WORKER_TEST: &str = "store::sqlite_experiment::tests::worker";

// The test executable is process A. It starts a second copy as process B.
// Each marker is emitted after the corresponding operation, and B blocks
// on its stdin until A advances it or kills it.
#[test]
fn worker() {
    let Some(path) = std::env::var_os(WORKER_PATH) else {
        return;
    };
    let mut engine = Engine::open(Path::new(&path)).unwrap();
    let barrier = |phase| {
        println!("\n{PROTOCOL_PREFIX}{phase}");
        io::stdout().flush().unwrap();
        let mut command = String::new();
        io::stdin().read_line(&mut command).unwrap();
        assert_eq!(command.trim_end(), "continue");
    };
    match std::env::var(WORKER_MODE).unwrap().as_str() {
        "owner" => barrier("owned"),
        "publish" => {
            assert_eq!(engine.accept(11.0).unwrap(), 2);
            let prepared = engine.prepare().unwrap().unwrap();
            barrier("prepared");
            engine
                .publish(prepared, || barrier("before-commit"))
                .unwrap();
            barrier("after-commit");
            let checkpoint: (i64, i64, i64) = engine
                .db
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .unwrap();
            assert_eq!(checkpoint, (0, 0, 0));
            barrier("reclaimed");
        }
        mode => panic!("unknown worker mode {mode}"),
    }
}

struct Worker {
    child: Child,
    input: ChildStdin,
    phases: Receiver<String>,
}

impl Worker {
    fn start(path: &Path, mode: &str) -> Self {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", WORKER_TEST, "--nocapture"])
            .env(WORKER_PATH, path)
            .env(WORKER_MODE, mode)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let output = child.stdout.take().unwrap();
        let (send, phases) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                let line = line.unwrap();
                if let Some(phase) = line.strip_prefix(PROTOCOL_PREFIX) {
                    if send.send(phase.to_owned()).is_err() {
                        break;
                    }
                } else if !line.is_empty() {
                    eprintln!("SQLite worker: {line}");
                }
            }
        });
        Self {
            child,
            input,
            phases,
        }
    }

    fn expect(&self, phase: &str) {
        let actual = self
            .phases
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|error| panic!("waiting for SQLite worker at {phase}: {error}"));
        assert_eq!(actual, phase);
    }

    fn advance(&mut self) {
        self.input.write_all(b"continue\n").unwrap();
    }

    fn finish(mut self) {
        self.advance();
        assert!(self.child.wait().unwrap().success());
    }

    fn kill(mut self) {
        self.child.kill().unwrap();
        assert!(!self.child.wait().unwrap().success());
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn initial(path: &Path) -> (Snapshot, [i64; 2]) {
    let mut engine = Engine::open(path).unwrap();
    let mode = engine
        .db
        .query_row("PRAGMA journal_mode", [], |row| row.get::<_, String>(0))
        .unwrap();
    assert_eq!(mode, "wal");
    for (pragma, expected) in [("synchronous", 2), ("fullfsync", 1)] {
        let actual: i64 = engine
            .db
            .pragma_query_value(None, pragma, |row| row.get(0))
            .unwrap();
        assert_eq!(actual, expected, "{pragma}");
    }
    assert_eq!(engine.accept(10.0).unwrap(), 1);
    let prepared = engine.prepare().unwrap().unwrap();
    engine.publish(prepared, || {}).unwrap();
    let snapshot = engine.snapshot().unwrap();
    assert_eq!(snapshot.epoch, 1);
    let ids = STREAMS.map(|stream| {
        engine
            .db
            .query_row(
                "SELECT block_id FROM block_directory WHERE stream = ?1",
                [stream],
                |row| row.get(0),
            )
            .unwrap()
    });
    // No snapshot values have been read. The connection and owner lock close.
    (snapshot, ids)
}

fn check_visible(path: &Path, epoch: u64, values: [f64; 2]) {
    let db = reader(path).unwrap();
    assert_eq!(
        published(&db).unwrap(),
        Published {
            epoch,
            applied: epoch,
        }
    );
    let fresh = Snapshot::capture(path, &db).unwrap();
    drop(db);
    assert_eq!(fresh.epoch, epoch);
    assert_eq!(fresh.values().unwrap(), values);
}

fn check_blocks(db: &Connection, original: [i64; 2], replaced: bool) {
    let count: u64 = db
        .query_row("SELECT count(*) FROM blocks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 2);
    for (stream, old_id) in STREAMS.into_iter().zip(original) {
        let current: i64 = db
            .query_row(
                "SELECT block_id FROM block_directory WHERE stream = ?1",
                [stream],
                |row| row.get(0),
            )
            .unwrap();
        let exists: bool = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM blocks WHERE id = ?1)",
                [old_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(current != old_id, replaced);
        assert_eq!(exists, !replaced);
    }
}

fn check_publication_log(db: &Connection, expected_epochs: &[(u64, u64)]) {
    let epochs = db
        .prepare("SELECT epoch, applied FROM epochs ORDER BY epoch")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<(u64, u64)>>>()
        .unwrap();
    let inbox = db
        .prepare("SELECT sequence, source FROM inbox ORDER BY sequence")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<Vec<(u64, f64)>>>()
        .unwrap();
    assert_eq!(epochs, expected_epochs);
    assert_eq!(inbox, [(1, 10.0), (2, 11.0)]);
}

#[test]
fn unread_snapshot_survives_takeover_and_block_reclamation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite");
    // Small pages give the tiny Parquet fixtures overflow pages of their
    // own, so the test can observe SQLite releasing those pages for reuse.
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA page_size = 1024; VACUUM;")
        .unwrap();
    drop(db);
    let (snapshot, original) = initial(&path);
    let free_pages = |db: &Connection| -> i64 {
        db.pragma_query_value(None, "freelist_count", |row| row.get(0))
            .unwrap()
    };
    let pages_before = free_pages(&reader(&path).unwrap());

    let mut worker = Worker::start(&path, "publish");
    worker.expect("prepared");
    check_visible(&path, 1, [10.0, 20.0]);
    check_publication_log(&reader(&path).unwrap(), &[(1, 1)]);
    worker.advance();
    worker.expect("before-commit");
    check_visible(&path, 1, [10.0, 20.0]);
    worker.advance();
    worker.expect("after-commit");
    worker.advance();
    worker.expect("reclaimed");

    let db = reader(&path).unwrap();
    check_blocks(&db, original, true);
    let pages_after = free_pages(&db);
    assert!(
        pages_after >= pages_before + 2,
        "expected at least two pages back on the freelist ({pages_before} -> {pages_after})"
    );
    drop(db);
    assert_eq!(snapshot.values().unwrap(), [10.0, 20.0]);
    check_visible(&path, 2, [11.0, 22.0]);
    check_publication_log(&reader(&path).unwrap(), &[(1, 1), (2, 2)]);
    worker.finish();
}

#[test]
fn killed_before_commit_recovers_pending_correction() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite");
    let (snapshot, original) = initial(&path);
    let mut worker = Worker::start(&path, "publish");
    worker.expect("prepared");
    worker.advance();
    worker.expect("before-commit");
    worker.kill();

    let mut engine = Engine::open(&path).unwrap();
    check_visible(&path, 1, [10.0, 20.0]);
    check_blocks(&engine.db, original, false);
    check_publication_log(&engine.db, &[(1, 1)]);
    let pending = engine.prepare().unwrap().unwrap();
    assert_eq!(
        pending.next,
        Published {
            epoch: 2,
            applied: 2,
        }
    );
    engine.publish(pending, || {}).unwrap();
    check_visible(&path, 2, [11.0, 22.0]);
    check_publication_log(&engine.db, &[(1, 1), (2, 2)]);
    assert!(engine.prepare().unwrap().is_none());
    assert_eq!(snapshot.values().unwrap(), [10.0, 20.0]);
}

#[test]
fn killed_after_commit_recovers_both_values_and_one_applied_receipt() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite");
    let (snapshot, original) = initial(&path);
    let mut worker = Worker::start(&path, "publish");
    worker.expect("prepared");
    worker.advance();
    worker.expect("before-commit");
    worker.advance();
    worker.expect("after-commit");
    worker.kill();

    let engine = Engine::open(&path).unwrap();
    check_visible(&path, 2, [11.0, 22.0]);
    check_blocks(&engine.db, original, true);
    check_publication_log(&engine.db, &[(1, 1), (2, 2)]);
    assert!(engine.prepare().unwrap().is_none());
    assert_eq!(snapshot.values().unwrap(), [10.0, 20.0]);
}

#[test]
fn second_writer_is_refused_while_snapshots_are_readable() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite");
    let (snapshot, _) = initial(&path);
    let worker = Worker::start(&path, "owner");
    worker.expect("owned");
    assert!(matches!(
        Engine::open(&path),
        Err(ExperimentError::Owner(TryLockError::WouldBlock))
    ));
    assert_eq!(snapshot.values().unwrap(), [10.0, 20.0]);
    check_visible(&path, 1, [10.0, 20.0]);
    worker.finish();
    Engine::open(&path).unwrap();
}

#[test]
fn snapshot_rejects_a_different_database_at_the_same_path() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("store.sqlite");
    let (snapshot, _) = initial(&path);
    std::fs::remove_file(&path).unwrap();
    let (replacement, _) = initial(&path);

    assert_eq!(snapshot.epoch, replacement.epoch);
    assert_ne!(snapshot.database_id, replacement.database_id);
    assert!(matches!(
        snapshot.values(),
        Err(ExperimentError::Invalid("snapshot database was replaced"))
    ));
}
