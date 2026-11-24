# Escapement milestone 4 Python bindings and measurements

`escapement-next` provides `escapement_next.Engine` for DuckDB and
PostgreSQL. It accepts Arrow streams and record batches for writes,
returns lazy Arrow streams for reads and versions, and exposes the
preview, snapshot, receipt, and epoch APIs. The package has its own
maturin project and `uv.lock`. The wheel targets the CPython 3.11 stable
ABI. [Python API README](README.md)

## Deployment and Arrow ownership

Activation accepts the same three JSON tables that the Rust log
encodes. It saves the source of each named module at its digest and
reuses the stored version across restarts. Module discovery visits the
Python path without importing the module or its parents in the
caller. Workers use normal imports for parent initializers, sibling
modules, and libraries. Those files are part of the worker
environment. Standalone modules require only their own captured
source.

The Rust binding moves Arrow C structs through named Python capsules.
The receiving library owns the release callback after the move.
The tests compare the actual buffers from the C stream with the
buffers PyArrow and Polars receive. Admission, snapshot waits, page
fetching, and close release the GIL. Rust gained a shared shutdown
method so a non-draining close wakes receipt waiters while leaving
unapplied requests durable across reopening. [Arrow PyCapsule interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)

The export is single-use. For another read of the same snapshot, call
`snapshot.read` again. Exception classes cover immediate engine errors.
An error while consuming an exported stream travels through the C
stream interface and appears as an Arrow-library error.
[Arrow C stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html)

## Measurement setup

Both backends used 112 streams sampled once a minute for 90 days, for
14,515,200 source rows. The Rust benchmark loaded the shared store
fixture. A Python process then called the public bindings, with
CPython 3.14.2, PyArrow 23.0.1, and Polars 1.44.2 on a 16-logical-CPU
Intel Core Ultra 7 255H. The database versions were DuckDB 2.0.0 and
PostgreSQL 18.7.0. PostgreSQL ran locally and the tables were analyzed
after loading. The engine used four workers for epochs and one for
refreshes.

Run from the Escapement directory with a PostgreSQL URL. The benchmark
creates and removes a temporary schema.

```sh
make bench-engine BENCH_POSTGRES="$ESCAPEMENT_TEST_POSTGRES"
```

### Reads through Python

Times are milliseconds and include consuming all returned Arrow
batches or obtaining the Python metadata. The medians use seven
timed calls after one warmup. The all-history extent uses three.
The design SQL figures used a separate DuckDB setup, so the difference
includes the engine's query execution and fixture differences as well
as the Python call.

| Call | DuckDB | PostgreSQL | Design DuckDB SQL |
| --- | ---: | ---: | ---: |
| One stream, one day | 4.95 | 1.28 | 2.5 |
| Ten streams, one day | 11.23 | 10.02 | 2.5 |
| One stream, 90 days | 99.07 | 76.75 | 31 |
| Newest per stream, one day | 10.28 | 2.42 | 1.8 |
| Newest three per stream, unbounded | 11.58 | 2.62 | 24 |
| Historical read of one corrected day | 4.55 | 1.42 | 1.6 |
| Extent of all streams, one day | 5.85 | 10.89 | 2.8 |
| Extent of all streams, unbounded | 13.43 | 412.07 | 13 |
| Changed intervals after the one-day correction | 2.41 | 5.74 | 9 |

### Admission and publication latency

Each trial submitted 256 single-row writes. The request rate covers
admission from Python. A separate Python thread consumed receipts
and waited for their epochs, so the latency includes the caller's
queue and wait. Each trial used a distinct event-time range.

| Backend | Writers | Epoch request cap | Requests per second | Admission commits | Mean requests per epoch | Receipt p50 | Receipt p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| DuckDB | 1 | 128 | 78.4 | 256 | 2.98 | 55 ms | 80 ms |
| DuckDB | 8 | 128 | 238.3 | 64 | 9.85 | 62 ms | 92 ms |
| DuckDB | 8 | 16 | 289.9 | 64 | 12.19 | 65 ms | 91 ms |
| DuckDB | 8 | 1 | 232.7 | 64 | 1.00 | 2,751 ms | 5,057 ms |
| PostgreSQL | 1 | 128 | 214.6 | 256 | 1.45 | 10 ms | 27 ms |
| PostgreSQL | 8 | 128 | 799.1 | 65 | 6.92 | 14 ms | 21 ms |
| PostgreSQL | 8 | 16 | 716.8 | 64 | 5.12 | 11 ms | 20 ms |
| PostgreSQL | 8 | 1 | 718.1 | 64 | 1.00 | 576 ms | 1,067 ms |

Eight writers shared about four receipts per admission commit on
both databases. An epoch cap of one accumulated a publication backlog.
Caps of 16 and 128 had similar p95 receipt waits in these trials, with
roughly five to twelve requests per epoch on average.

### Deployment, repair, and refresh lag

The synchronous deployment added one vectorized hourly mean over one
stream's whole history. Activation includes capturing the module and
starting a cold epoch worker. The correction changed 1,440 input
readings spanning 24 windows. Each deployment and correction figure
is one end-to-end observation.

The asynchronous run submitted 30 new readings at 10 Hz and polled for
visible output every 50 ms. The interval setting was one second. All
30 rows became visible on each backend.

| Operation | DuckDB | PostgreSQL |
| --- | ---: | ---: |
| Preview the 90-day deployment | 9.57 ms | 19.86 ms |
| Activate through publication | 381.76 ms | 420.82 ms |
| Correct one stream's day through publication | 63.12 ms | 36.75 ms |
| Refresh lag p50 | 1,006 ms | 847 ms |
| Refresh lag p95 | 1,796 ms | 1,693 ms |

The refresh runs caught up after the last write. The one-second
setting yielded p95 visibility around 1.7 to 1.8 seconds in this
workload.

## Verification

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo clippy --all-targets --no-default-features --locked -- -D warnings
make test-engine
uv run --project crates/python --locked pytest crates/python/tests
uv build --wheel crates/python
```

The Python cases cover Arrow import and ownership, a Python mean and
alarm DAG with a late reading and a correction, own-output repair,
concurrent admissions, the six exception classes, GIL release,
receipts and captured bytes across reopen, and closing with pending
requests. All ten passed on CPython 3.14.2 and against the installed
`cp311-abi3` wheel on CPython 3.11.13. Both Python packages were
imported in one interpreter. PostgreSQL was exercised in the Rust
suite and the Python benchmark. The optional TimescaleDB cases
skipped because no test server was configured.
