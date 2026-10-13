# Repository map

The Rust library owns the durable computation protocol. Python declarations,
adapters, examples, and load experiments use that protocol rather than implementing
another scheduler.

| Path | Responsibility |
| --- | --- |
| `src/model.rs` | Keys, readings, memberships, plans, snapshots, changes and reports |
| `src/engine.rs` | Admission validation, bounded epoch orchestration, reads and feeds |
| `src/store.rs` | DuckDB schema, retry identities, recovery, atomic publication and owner lock |
| `src/plan.rs` | Plan validation, stream ownership and dependency compilation |
| `src/scheduler.rs` | Affected groups, ready tasks, staged relations, recompute and diff |
| `src/executor.rs` | Native functions and bounded subprocess/Arrow execution |
| `src/processor.rs` | Background driving, pause/retry, receipt waits, shutdown and volatile stats |
| `src/bin/softsensor.rs` | Synchronous local JSON command driver |
| `bindings/python/src/lib.rs` | PyO3 objects and GIL-releasing Rust calls |
| `python/softsensor/__init__.py` | Typed data-only declarations and native API exports |
| `python/softsensor/acquirium.py` | Numeric batch normalization, background ownership and Arrow reads |
| `python/worker.py` | Load pinned function bytes and translate Arrow group input/output |
| `python/client.py` | Client for the local command driver |
| `examples/first_soft_sensor.py` | First book lesson: native graph-selected mean, correction and reopen |
| `examples/demo.py`, `examples/demo.rs` | Eight-step correctness scenario with real Python functions |
| `examples/live/` | Separate generator, RDF-selected DAG, functions, consumer and runner |
| `examples/rdf_selection.py` | rdflib/SPARQL resolution of a selection into memberships |
| `examples/provenance_graph.py` | Reference rdflib mirror of the `epochs` feed |
| `benchmarks/` | Seeded workload generation, timing correlation, sweeps and result export |
| `docs/`, `myst.yml` | Book pages (concepts, guide, tutorials, how-to, reference, design) and navigation |
| `docs/diagrams/`, `scripts/build_docs.py` | Editable Benitoite sources and checked SVG/book pipeline |

## Where to check a claim

| Concern | Evidence |
| --- | --- |
| Keys, ownership, declarations, bounds and empty selections | `tests/contracts.rs` |
| Corrections, parallel dependencies, pinned snapshots and full-recompute equivalence | `tests/epochs.rs` |
| Worker failures, schema checks, digest mismatch and resource bounds | `tests/python.rs` |
| Process exits around commit and durable recovery | `tests/recovery.rs` |
| Background lifecycle, retry and bounded timing reports | `tests/processor.rs` |
| Binding and command-client behavior | `python/test_bindings.py`, `python/test_client.py` |
| Bridge normalization, persistence and metadata repair | `python/test_acquirium.py` |
| Live DAG correctness | `python/test_live_example.py` |
| Load deadlines, measurement boundaries, rejection and independent result checks | `python/test_benchmarks.py` |

These tests establish implementation evidence for the current slice. The
[semantic core](../../CORE.md) states the conditional correctness argument; the
[future-work page](../design/future-work.md) records planned extensions.
