//! JSON-lines command driver for embedding/service integration experiments.
use escapement_core::*;
use serde::{Deserialize, Serialize};
use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    time::Duration,
};

#[derive(Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
enum Command {
    Submit {
        source: String,
        request_id: String,
        request: Request,
    },
    Step,
    Snapshot,
    ReadAfter {
        sequence: u64,
        #[serde(default)]
        timeout_ms: u64,
    },
    Changes {
        #[serde(default)]
        epoch: u64,
        #[serde(default)]
        ordinal: u64,
        limit: usize,
    },
    Epochs {
        #[serde(default)]
        epoch: u64,
        limit: usize,
    },
    /// Readings as published by `epoch` (default: latest).
    Query {
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        epoch: Option<u64>,
        limit: usize,
    },
    Versions {
        stream: String,
        start: Option<i64>,
        end: Option<i64>,
        limit: usize,
    },
    Explain {
        key: Key,
        epoch: Option<u64>,
    },
}

const MAX_COMMAND_BYTES: u64 = 5 * 1024 * 1024;

fn json<T: Serialize>(value: T) -> Result<serde_json::Value> {
    Ok(serde_json::to_value(value)?)
}
fn range(start: Option<i64>, end: Option<i64>, limit: usize) -> Range {
    Range {
        start,
        end,
        limit,
        descending: false,
    }
}
fn snapshot(snapshot: Snapshot) -> Result<serde_json::Value> {
    let readings = snapshot.all_readings().collect::<Result<Vec<_>>>()?;
    Ok(
        serde_json::json!({"epoch": snapshot.epoch, "applied": snapshot.applied,
        "plan": snapshot.plan, "readings": readings }),
    )
}

fn run(engine: &Engine, command: Command) -> Result<serde_json::Value> {
    match command {
        Command::Submit {
            source,
            request_id,
            request,
        } => json(engine.submit(&source, &request_id, request)?),
        Command::Step => json(engine.step()?),
        Command::Snapshot => snapshot(engine.snapshot()?),
        Command::ReadAfter {
            sequence,
            timeout_ms,
        } => snapshot(engine.read_after(Receipt { sequence }, Duration::from_millis(timeout_ms))?),
        Command::Changes {
            epoch,
            ordinal,
            limit,
        } => json(engine.changes(epoch, ordinal, limit)?),
        Command::Epochs { epoch, limit } => json(engine.epochs(epoch, limit)?),
        Command::Query {
            stream,
            start,
            end,
            epoch,
            limit,
        } => json(engine.query(&stream, range(start, end, limit), epoch)?),
        Command::Versions {
            stream,
            start,
            end,
            limit,
        } => json(engine.versions(&stream, range(start, end, limit))?),
        Command::Explain { key, epoch } => json(engine.explain(&key, epoch)?),
    }
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .ok_or("usage: escapement DATABASE [PYTHON_EXECUTABLE]")?;
    let executor: Arc<dyn Executor> = if let Some(python) = args.next() {
        Arc::new(PythonExecutor::new(python))
    } else {
        Arc::new(NativeExecutor)
    };
    let engine = Engine::open(path, Limits::default(), executor)?;
    let stdin = io::stdin();
    let mut stdout = io::stdout().lock();
    // Bound command reads, including malformed clients that never send a newline.
    let mut reader = stdin.lock();
    loop {
        let mut bytes = Vec::new();
        let mut bounded = std::io::Read::take(&mut reader, MAX_COMMAND_BYTES + 1);
        let n = bounded.read_until(b'\n', &mut bytes)?;
        if n == 0 {
            break;
        }
        if n as u64 > MAX_COMMAND_BYTES {
            return Err("command line exceeds 5 MiB".into());
        }
        let result = serde_json::from_slice::<Command>(&bytes)
            .map_err(Error::from)
            .and_then(|cmd| run(&engine, cmd));
        let response = match result {
            Ok(result) => serde_json::json!({"ok": true, "result": result}),
            Err(error) => serde_json::json!({"ok": false, "error": error.to_string()}),
        };
        serde_json::to_writer(&mut stdout, &response)?;
        writeln!(stdout)?;
        stdout.flush()?;
    }
    Ok(())
}
