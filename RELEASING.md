# Releasing Escapement

The Python package is `escapement-db` on PyPI and imports as `escapement`.
Cargo's workspace version supplies the package version. For example,
`0.5.0-alpha.4` becomes `0.5.0a4` on PyPI.

The `release.yml` workflow uses the existing `pypi` environment and
[PyPI Trusted Publishing](https://docs.pypi.org/trusted-publishers/adding-a-publisher/).
The explicit `publish` dispatch is the release approval. GitHub environment
reviewers, when configured, can also review the publish job.

## Local checks

| Command | Coverage |
| --- | --- |
| `make check` | Formatting, Clippy, release metadata, and the Parquet and storage policy tests |
| `make verify` | The full supported Rust and Python suites, including recovery and the example |
| `make release-check` | Build a wheel and smoke-test it in clean Python 3.11 through 3.14 environments |
| `make release-check WHEEL=/path/to/candidate.whl` | Run the same clean-install checks on a downloaded wheel |

The local wheel checks install binary dependencies in fresh environments. The
same smoke test exercises a Python worker, initial writes, sealing, a correction,
a backup, and reopening on every release platform.

`make release-compat` checks a candidate wheel against Acquirium and against
the previous release. It needs two Acquirium checkouts: the candidate, and one
whose lock file selects the previous Escapement release. Run `uv sync --locked`
in the second to create its interpreter. The check uses the candidate's locked
dependencies, replaces its Escapement package with the wheel, and runs on
disposable stores:

- `scripts/rehearse_upgrade.py` opens a store that the previous release left
  with writes still waiting, and checks every reading, retry and derived value.
- Acquirium's whole test suite runs on the candidate. Its migration test copies
  from a server on the previous release, and restores and rolls back to it.

Run it on Linux or macOS. It takes about 20 minutes, mostly in the suite.

```sh
LEGACY_PYTHON=/path/to/previous-acquirium/.venv/bin/python make release-compat \
  WHEEL=/path/to/candidate.whl ACQUIRIUM=/path/to/acquirium
```

The 0.5 package ships DuckDB. Clippy and the minimum Rust version job
still compile the experimental PostgreSQL backend. To run its tests,
use `make test-postgres` or select `postgres` in a manual CI run.

## Prepare a release

1. Set the version in the workspace section of `Cargo.toml`. Run
   `cargo update -w` and `uv lock --project crates/python`. Add the matching
   section to `CHANGELOG.md`.
2. Run `make verify` and `make release-check`. Merge the versioned candidate
   to `main` and confirm CI succeeds for that commit.
3. Dispatch **Release** on `main` with operation **prepare**.

   ```sh
   gh workflow run release.yml --ref main -f operation=prepare
   ```

4. The run builds seven `cp311-abi3` wheels for Linux (glibc and musl, x86_64 and
   aarch64), macOS (Intel and Apple Silicon), and Windows x64. It smoke-tests
   each wheel on Python 3.11 and 3.14. A wheel built from the exact source archive
   must pass the smoke test too. GitHub saves the bundle after the build,
   smoke tests, and CI for the same commit succeed.
5. Download `tested-release` from the preparation run and run the Acquirium
   compatibility check on the Linux wheel. The bundle contains the seven wheels,
   the source archive, release notes, SHA-256 hashes, and the source commit.
   Use the preparation run ID printed in the workflow summary. Artifacts remain
   available for the repository's configured retention period.

   ```sh
   gh run download RUN_ID -n tested-release -D release-bundle
   gh workflow run release.yml --ref main -f operation=verify -f prepared_run=RUN_ID
   ```

The verification run downloads the bundle by artifact ID from the successful
preparation run and checks its source commit, file inventory, and hashes.
If changes land on `main` before publication, prepare again from the new
commit. If preparation fails or the bundle expires, start a new preparation run.
The same version can be prepared again while it remains unpublished.

## Publish an approved bundle

Once release approval is given, dispatch **publish** with the successful
preparation run ID. The selected `main` commit must match the bundle.

```sh
gh workflow run release.yml --ref main -f operation=publish -f prepared_run=RUN_ID
```

The workflow uploads the verified files to PyPI with attestations. After the
upload succeeds it creates the GitHub tag at the prepared commit and attaches
the same files and checksums to the GitHub release. Tags by themselves do not
trigger a release.

If an upload is interrupted, dispatch `publish` again with the same bundle.
It checks the hashes of any files already on PyPI before resuming, then checks
that PyPI serves all eight approved files before tagging. If only the GitHub
release job failed, rerun that job. A published file with a different hash
requires a new version.

## Performance checks

- Main and pull request CI run a small DuckDB fixture. It checks completion
  and records timings without imposing a hosted-runner latency target.
- The nightly **Store benchmark** measures the same operations on a larger
  fixture and retains logs with the commit and runner hardware. Compare runs
  on comparable hosts before attributing a latency change to code.
- Run `make bench-sustained BENCH_PYTHON=/path/to/candidate/bin/python`
  on a quiet host for the Acquirium 20,000-sample/s mixed workload. Use an
  interpreter with the candidate wheel, Acquirium, NumPy and psutil installed.
  This writes a summary and per-request trace under `target/benchmarks/sustained`.
- Use the [full replay](benchmarks/layout10/README.md) for major storage changes
  and release candidates. Record the compared inputs and commit with the evidence.
