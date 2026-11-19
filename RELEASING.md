# Releasing

`escapement-core` (crates.io) and `escapement-db` (PyPI) are released together
at one version. That version lives in `[workspace.package]` in `Cargo.toml`;
both crates inherit it, and maturin gives it to the wheel.

## One-time setup

Do these steps before the first release.

1. **PyPI.** Under *Your projects → Publishing*, add a pending trusted publisher
   for project `escapement-db`. Use owner `gtfierro`, repository `escapement`,
   workflow `release.yml` and environment `pypi`. No token is needed.
2. **crates.io.** Trusted publishing works only for a crate that already
   exists, so the first release needs a token. Create a token with the
   `publish-new` and `publish-update` scopes and store it as the
   `CARGO_REGISTRY_TOKEN` secret of a `crates-io` environment. After 0.1.0 is
   published, add a trusted publisher on the crate's settings page (workflow
   `release.yml`, environment `crates-io`). Then delete the secret and revoke
   the token, and the workflow will use OIDC from then on.
3. **GitHub environments.** Create `pypi` and `crates-io` under *Settings →
   Environments*. Requiring a reviewer on both makes each publish wait for a
   click.
4. **Runners.** The release builds Linux aarch64 wheels on `ubuntu-24.04-arm`
   and tests the Intel macOS wheel on `macos-15-intel`. Check that the
   repository's plan offers both; arm64 runners are free only for public
   repositories. Private-repository minutes on macOS cost 10× and on Windows
   2× the Linux rate.

## Each release

1. Make sure CI is green on `main`.
2. Set the new version in `Cargo.toml` under `[workspace.package]`, then run
   `cargo update -w` and `uv lock`.
3. Rename `## Unreleased` in `CHANGELOG.md` to `## X.Y.Z`, and add a new empty
   `## Unreleased` above it.
4. Run `make lint test` and `python3 scripts/check_release.py --tag vX.Y.Z`,
   then commit.
5. Optional dry run: start *Actions → Release → Run workflow* on `main`. It
   builds and smoke-tests every wheel and publishes nothing.
6. Tag and push:

   ```sh
   git tag -a vX.Y.Z -m "Escapement X.Y.Z"
   git push origin vX.Y.Z
   ```

The workflow then works through these steps:

1. Rerun CI on the tagged commit.
2. Build wheels: Linux x86_64 and aarch64 (manylinux_2_28), macOS arm64 and
   x86_64 (11.0+), Windows x64, and an sdist.
3. Install each wheel on its own platform under Python 3.11 and 3.14, and run
   `scripts/smoke_wheel.py`.
4. Publish the crate to crates.io and the wheels and sdist to PyPI, with
   attestations.
5. Create a GitHub release with the changelog section and every artifact.

A tag with a suffix, such as `v0.2.0-rc.1`, becomes a GitHub pre-release and a
PyPI pre-release (`0.2.0rc1`).

If a publish step fails, rerun the failed jobs after fixing the cause; nothing
from a failed run needs to be cleaned up. crates.io and PyPI never accept the
same version twice, so a bad release is fixed with a new version, not a
re-tag.
