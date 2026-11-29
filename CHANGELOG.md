# Changelog

Escapement follows [Semantic Versioning](https://semver.org). It is released
as the Python package `escapement-db` on PyPI, imported as `escapement`. The
release workflow publishes a tag `vX.Y.Z` only when this file has a
`## X.Y.Z` heading, and the section under that heading becomes the GitHub
release notes.

## Unreleased

## 0.2.0

- Publish application catalog revisions with readings or plan activations.
  Snapshots report the revision at their epoch.
- Keep pinned snapshots and open Arrow readers readable as retention advances.
  A failed prune leaves the retention point unchanged.
- Admit grouped writes with one durable receipt. Their retry identities are kept
  until the caller acknowledges finalization.
- Activate plans with supplied Python source bytes, including virtual filenames.
- Opening a layout 5 store upgrades it to layout 6 in place, preserving
  published data and pending requests. Rolling back to v0.1.3 requires a
  pre-upgrade backup. For layout 4, copy published raw readings into a fresh
  store with the Acquirium migration command.

## 0.1.3

- The inbox stores reading writes as Arrow IPC to preserve their Float64
  bits. Plan and control requests use JSON with round-trip float decoding.
- Admission reuses the encoded payload for the size limit, retry digest,
  and database write.
- This release opens layout 5 stores. Use a fresh store and copy published raw
  readings through the Acquirium migration command when moving from layout 4.

## 0.1.2

The first published `escapement-db` release includes the epoch engine described
in 0.1.0 below and the refresh fix from 0.1.1.

- Include `tzdata` so PyArrow can convert UTC timestamps on systems without a time zone database.
- Run the Windows Python suite against the release wheel while the Rust suite builds.

## 0.1.1

- Stop an asynchronous refresh when its pinned definition has been superseded.
  Renaming an output during a refresh now lets the worker move on to the new
  definition without staging rows for the old stream.

## 0.1.0

The initial release candidate for `escapement-db`, the epoch engine's Python package.

- Atomic epochs. Writes are admitted to a durable inbox, and each epoch
  applies a prefix of them and publishes the source changes and every derived
  change together. Readers pin an epoch and never wait.
- Plans of templates, instances and bindings. Python functions over Polars
  frames run once per window or once per run in vectorized mode, in a pool of
  isolated worker processes. An asynchronous template is refreshed outside
  the epochs and published when it finishes.
- Late readings, corrections, deletes, binding changes and new function code
  re-run only the windows they reach, and only results that differ are
  published.
- Snapshots read rows, extents, descriptions, version history, a change feed
  and the plan as of their epoch, as Arrow streams. `prune` sets how far back
  history can be read.
- Storage in DuckDB, or in PostgreSQL through a `postgres://` URL.
- Python wheels for glibc and musl Linux (x86_64, aarch64), macOS (arm64,
  x86_64), and Windows (x64), all using the stable ABI for standard CPython
  3.11 and later.

The previous engine, the `escapement-core` crate and its Python API, was never
released and has been removed.
