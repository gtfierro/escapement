//! JSON-lines command driver for embedding/service integration experiments.
use serde::{Deserialize, Serialize};
use softsensor_core::*;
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
    Provenance {
        limit: usize,
    },
    Explain {
        key: Key,
        epoch: Option<u64>,
    },
    AckProvenance {
        id: u64,
    },
}

fn json<T: Serialize>(value: T) -> Result<serde_json::Value> {
    Ok(serde_json::to_value(value)?)
}
fn snapshot(snapshot: Snapshot) -> Result<serde_json::Value> {
    json(
        serde_json::json!({"epoch": snapshot.epoch, "applied": snapshot.applied,
        "plan": snapshot.plan, "readings": snapshot.all_readings().collect::<Vec<_>>() }),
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
        Command::Provenance { limit } => json(engine.provenance(limit)?),
        Command::Explain { key, epoch } => json(engine.explain(&key, epoch)?),
        Command::AckProvenance { id } => {
            engine.ack_provenance(id)?;
            json(())
        }
    }
}

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .ok_or("usage: softsensor DATABASE [PYTHON_EXECUTABLE]")?;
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
        let mut bounded = std::io::Read::take(&mut reader, 5 * 1024 * 1024 + 1);
        let n = bounded.read_until(b'\n', &mut bytes)?;
        if n == 0 {
            break;
        }
        if n > 5 * 1024 * 1024 {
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
