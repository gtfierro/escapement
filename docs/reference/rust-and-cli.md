# Rust and CLI

The engine is the Rust crate `escapement_core`. The Python package wraps it,
and a small command-line driver exposes it as JSON lines.

## Rust

```rust,no_run
use escapement_core::*;
use std::sync::Arc;

fn main() -> Result<()> {
    let engine = Engine::open("sensors.duckdb", Limits::default(), Arc::new(NativeExecutor))?;
    let receipt = engine.submit("gateway", "batch-1", Request::Mutations {
        mutations: vec![Mutation::Put {
            key: Key::new("urn:sensor:temperature", 1_000_000_000),
            data: Value::new(21.5),
        }],
    })?;
    engine.step()?;
    let snapshot = engine.read_after(receipt, std::time::Duration::ZERO)?;
    assert_eq!(snapshot.readings("urn:sensor:temperature").len(), 1);
    Ok(())
}
```

| Python | Rust |
| --- | --- |
| `Engine(path, workers=…)` | `Engine::open(path, Limits, executor)` |
| `ingest(source, id, mutations)` | `submit(source, id, Request::Mutations { mutations })` |
| `activate(id, plan)` | `submit(source, id, Request::Activate { plan })` |
| `preview(plan)` | `preview(plan)` |
| `step()` | `step()` |
| `start()` | `Processor::start(engine, interval)` |
| `read_after(receipt, timeout=)` | `read_after(receipt, timeout)` |
| `snapshot()`, `status()` | `snapshot()`, `status()` |
| `query(stream, epoch=)` | `query(stream, Range, epoch)` |
| `versions(stream)` | `versions(stream, Range)` |
| `changes(epoch=, ordinal=)` | `changes(epoch, ordinal, limit)` |
| `epochs(epoch=)` | `epochs(epoch, limit)` |
| `explain(stream, time, epoch=)` | `explain(&key, epoch)` |

Share an `Engine` across threads with `Arc`. Dropping it releases the database.

The executor runs functions. `NativeExecutor` runs only native functions;
`PythonExecutor` runs both. `Limits` holds every [limit](data-model.md#limits),
and is the only way to set the ones Python does not expose. A PostgreSQL store
needs the `postgres` cargo feature.

## Command-line driver

```sh
cargo build --locked
target/debug/escapement /tmp/sensors.duckdb .venv/bin/python
```

Send one JSON command per line. Each reply is `{"ok": true, "result": …}` or
`{"ok": false, "error": …}`.

```json
{"command":"submit","source":"gateway","request_id":"1","request":{"kind":"mutations","mutations":[{"op":"put","key":{"stream":"urn:sensor:x","time":10},"data":{"value":21.5}}]}}
{"command":"step"}
{"command":"snapshot"}
```

Commands: `submit`, `step`, `snapshot`, `read_after`, `changes`, `epochs`,
`query`, `versions`, `explain`. A command may be at most 5 MiB.

The driver is synchronous: it handles one command at a time and has no
background processor. Send `step` before `read_after`, or the wait cannot
finish. [`python/client.py`](../../python/client.py) is a standard-library
client for it.

## Building the Python package

`uv sync --locked` builds the PyO3 extension (`bindings/python`) as
`escapement._native`, in release mode, and rebuilds it when Rust sources change.
The first build compiles DuckDB. To lint both crates:

```sh
cargo clippy --workspace --all-targets -- -D warnings
```
