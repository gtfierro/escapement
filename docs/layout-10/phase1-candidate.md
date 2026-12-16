# Phase 1 Python candidate on Neutra

The Linux x86-64 release wheel came from a Git archive of Escapement
`8b20e3e1720f9d0f23b384601030fce9163ac871`. Acquirium ran from
`f5b8ca72db88e4f0314385014743796a8b37dde6` on `scaling/layout10-app`.
The final binding rerun also includes the corrected test and
regenerated API reference at `3cd7e8d`. Both edits leave the wheel unchanged.

## Artifact identity

The builds used locked dependencies and default features with
profiling disabled. Two Git archive builds shared a Cargo target directory.
Their wheel files matched byte for byte.

| Item | SHA-256 |
|---|---|
| `escapement_db-0.4.5-cp311-abi3-linux_x86_64.whl` | `a90cc4ecc77d8dcd3ee980ed9516aac24d1c48e65e1bc2651cc190d26f8b0021` |
| Imported `escapement/_native.abi3.so` | `7e5d5b1e4ffab879a46c7c796ff30b08b106868c6585b16da80e739dfe211ebe` |

Local evidence is under `.claude/layout10-validation/phase1/candidate/final`
in the main checkout. The test interpreter was `release-venv/bin/python`.
Its path file adds the pinned Acquirium source and existing application
dependencies after its own site packages. The check in `release-identity.log`
compared every installed file under `escapement/` with the wheel contents
and recorded the actual module paths. This matters because the legacy
installation also reports version 0.4.5. CPython was 3.12.14, PyArrow
23.0.1, Polars 1.44.2, Python DuckDB 2.0.0 and pytest 9.1.1.

## Checks

| Check | Outcome | Local evidence |
|---|---|---|
| Binding suite including API reference | 34 passed | `bind-final.log` |
| Version consistency | 0.4.5 | `release.log` |
| Wheel smoke outside source directory | Mean, correction and reopen passed | `wheel-smoke.log` |
| Tanks example | Means of 21, 25 and 21 across epochs 5, 7 and 5 | `tanks.log` |
| Acquirium units | 1,552 passed and 4 optional tests skipped | `app-a.log`, `app-b.log`, `app-c.log` |
| Optional Pyomo rerun | All 3 passed | `extras.log` |
| Optional cloudpickle rerun | 1 passed | `cloudpickle.log` |
| Synthetic layout 8 and layout 10 migration | 3 passed | `migrate.log` |

Across those runs, **all 1,556 Acquirium unit tests passed**.
The optional reruns used a separate environment with locally cached
Pyomo 6.10.1 and Pint 0.24.4, plus cloudpickle 3.1.3 fetched from PyPI
for the codec test. Both used the same installed release package.
See `extras-identity.log` and `cloudpickle.log`.

The three groups cover all 81 test files under `tests/unit` exactly
once, as checked in `group-coverage.log`.
Group A contains `test_escapement_core.py`, `test_replacements.py` and
`test_semantic_transforms.py`. Sorting the remaining paths gives 51 files
in B and 27 in C. The lists are in `a.txt`, `b.txt` and `c.txt`. Each
group used `POLARS_MAX_THREADS=4`. The local HTTP tests ran outside
the sandbox with separate temporary stores.

The migration rehearsals use the external migration module at
`2fd4e65143742a3b15527e493b62411ebb911585`. A separate interpreter
seeds and verifies an actual layout 8 file. The candidate reads that
source through a pipe to the old HTTP test client. The 99 archived
source and fixture files matched that revision.
The layout 8 native module had SHA-256
`02c43450a4ff73d380945e641ebd86a481beff8f2e5f00777d5390d73b925d83`
in `legacy-identity.log`.

Layout 10 tests exercise restart, correction, restore and
recovery after a missing segment returns. All stores are disposable.
These checks leave deployment-scale migration open.

## Failures investigated

* The baseline at Escapement `b7e32e0` and Acquirium `cdccba8a` passed
  all 32 binding tests and three migration rehearsals. Acquirium had
  1,551 passes, four optional skips and one failure in the hourly cleaner.
  A four-thread Polars filter split 12 identical values of 0.1 into
  chunks of 11 and 1. The split produced zero standard deviation while
  the contiguous slice gave about 1.39 × 10⁻¹⁷. The mean rounded down by
  one unit in the last place. The scalar filter discarded the entire
  hour and the batch filter kept it. The cleaner now reduces contiguous
  values and keeps zero-spread signals. The regression forces chunk
  boundaries in two constant windows and checks that both survive.
  All seven batch transform tests passed at one and four threads after
  the change. The final wheel passed the same checks in `final-1.log` and
  `app-b.log`.
* On the candidate, the generated Python reference was missing
  `spill_limit` and `staging_reserve`. Regenerating it from the installed
  package corrected the reference.
* The new output accounting assertion compared the cumulative 1,434
  bytes written across two swaps with the largest swap of 717 bytes.
  The revised test records the first swap, computes the correction size
  from the cumulative counter and checks the maximum against both.
  See `bind.log` for the original failures.

## Reproduction

From an Escapement archive with the desired revision, build the wheel
with `uv build --offline --wheel --python 3.12 --out-dir "$WHEELS" crates/python`.
Install it in a fresh Python 3.12 environment containing the application
dependencies. Set `PY` to the absolute interpreter path and `APP` to the
Acquirium checkout. Set `LEGACY_PYTHON` to the isolated layout 8
interpreter before running the migration rehearsals. Use the
updated test and reference files from `3cd7e8d` for the binding check.

```sh
export POLARS_MAX_THREADS=4 ESCAPEMENT_PYTHON="$PY" LEGACY_PYTHON
"$PY" -B scripts/check_release.py
"$PY" -B -m pytest -q --import-mode=append crates/python/tests
"$PY" -B examples/tanks/main.py
smoke_directory=$(mktemp -d)
cp scripts/smoke_wheel.py "$smoke_directory/"
(cd "$smoke_directory" && "$PY" -B smoke_wheel.py 0.4.5)
cd "$APP"
"$PY" -B -m pytest -rs tests/unit
"$PY" -B -m pytest -q tests/rehearse_layout8.py tests/rehearse_layout10.py
```
