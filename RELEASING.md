# Releasing

Escapement is released as one Python package, `escapement-db` on PyPI,
imported as `escapement`. Its version lives in `[workspace.package]` in
`Cargo.toml`; every crate inherits it, and maturin gives it to the wheel. The
Rust crates are not published.

## One-time setup

Do these steps before the first release.

1. **PyPI.** Under *Your projects → Publishing*, add a pending trusted publisher
   for project `escapement-db`. Use owner `gtfierro`, repository `escapement`,
   workflow `release.yml` and environment `pypi`. No token is needed.
2. **GitHub environment.** Create `pypi` under *Settings → Environments*.
   Requiring a reviewer makes each publish wait for a click.
3. **Runners.** The release uses `ubuntu-24.04-arm` for Linux aarch64,
   `macos-15` for Apple Silicon, and `macos-15-intel` for Intel macOS. The
   workflow dry run checks that these runners are available to the repository.

## 0.5 backend scope

The Python package ships the DuckDB directory store on all supported platforms.
CI runs the DuckDB suite on Linux, macOS and Windows. Clippy and the minimum
Rust version check still compile all features. PostgreSQL lacks stream
retirement parity. Run its tests with `make test-postgres` or select
`postgres` in a manual CI run to include the TimescaleDB service.

## Each release

1. Set the new version in `Cargo.toml` under `[workspace.package]`, then run
   `cargo update -w` and `uv lock --project crates/python`.
2. Rename `## Unreleased` in `CHANGELOG.md` to `## X.Y.Z`, and add a new empty
   `## Unreleased` above it.
3. Run `make lint test` and `python3 scripts/check_release.py --tag vX.Y.Z`,
   then commit.
4. Push the release commit to `main` and confirm it has a push-triggered CI run.
5. Optional dry run: start *Actions → Release → Run workflow* on `main`. It
   builds and smoke-tests every wheel and publishes nothing.
6. Tag the release commit and push. Artifact builds can run while main CI finishes.

   ```sh
   git tag -a vX.Y.Z -m "Escapement X.Y.Z"
   git push origin vX.Y.Z
   ```

The workflow then works through these steps:

1. Build `cp311-abi3` wheels from `crates/python` for Linux x86_64 and aarch64
   (`manylinux_2_28` and `musllinux_1_2`), macOS arm64 and x86_64 (11.0+), and
   Windows x64. Build the source distribution and verify that it builds a wheel.
2. Install each wheel and its binary dependencies on the target platform under
   CPython 3.11 and 3.14, and run `scripts/smoke_wheel.py`.
3. Confirm that CI from a push to `main` passed for the tagged commit.
   The publish gate waits if that exact run is still in progress.
4. Publish the wheels and sdist to PyPI, with attestations.
5. Create a GitHub release with the changelog section and every artifact.

A tag with a suffix, such as `v0.2.0-rc.1`, becomes a GitHub pre-release and a
PyPI pre-release (`0.2.0rc1`).

If a publish step fails, rerun the failed jobs after fixing the cause; nothing
from a failed run needs to be cleaned up. PyPI never accepts the same version
twice, so a bad release is fixed with a new version, not a re-tag.
