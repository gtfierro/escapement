"""Run local release checks against installed wheels in temporary environments."""

import argparse
import os
from pathlib import Path
import subprocess
import sys
from zipfile import ZipFile
from tempfile import TemporaryDirectory

from release_bundle import python_version

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "crates/python"


def run(*command, cwd=ROOT, env=None):
    """Run one check without inheriting ambient Python import paths."""
    subprocess.run(command, cwd=cwd, env=env, check=True)


def interpreter(environment):
    """Find the interpreter uv created for this operating system."""
    return environment / ("Scripts/python.exe" if os.name == "nt" else "bin/python")


def verify(wheel, temp, environment):
    """Check package version, dependencies and behavior on each supported interpreter."""
    version = subprocess.check_output([sys.executable, ROOT / "scripts/check_release.py"], text=True).strip()
    if wheel is None:
        output = temp / "wheel"
        run("uv", "build", "--wheel", "--python", "3.11", PACKAGE, "--out-dir", output, env=environment)
        wheel, = output.glob("*.whl")
    # An editable build may leave interpreter-specific bytecode in the source tree.
    with ZipFile(wheel) as archive:
        if any(name.endswith(".pyc") for name in archive.namelist()):
            raise SystemExit("wheel contains cached Python bytecode")
    for minor in ("3.11", "3.12", "3.13", "3.14"):
        venv = temp / minor
        run("uv", "venv", "--python", minor, venv, env=environment)
        python = interpreter(venv)
        run("uv", "pip", "install", "--python", python, "--only-binary", ":all:", wheel, env=environment)
        run("uv", "pip", "check", "--python", python, env=environment)
        run(python, "-I", ROOT / "scripts/smoke_wheel.py", version, cwd=temp, env=environment)


def compatibility(wheel, app, temp, environment):
    """Overlay only Escapement on Acquirium's locked environment and run its suites."""
    if not (app / "tests/rehearse_layout8.py").is_file():
        raise SystemExit("Use an Acquirium checkout that contains the layout 8 and layout 10 rehearsals.")
    if not environment.get("LEGACY_PYTHON"):
        raise SystemExit("Set LEGACY_PYTHON to an interpreter with the previous Acquirium and its layout 8 Escapement.")
    venv = temp / "consumer"
    environment["UV_PROJECT_ENVIRONMENT"] = str(venv)
    run("uv", "sync", "--locked", "--python", "3.12", "--extra", "mqtt", "--extra", "pyomo",
        "--no-install-project", "--no-install-package", "escapement-db", cwd=app, env=environment)
    python = interpreter(venv)
    run("uv", "pip", "install", "--python", python, "--no-deps", "--reinstall", wheel, env=environment)
    run("uv", "pip", "check", "--python", python, env=environment)
    version = subprocess.check_output([sys.executable, ROOT / "scripts/check_release.py"], text=True).strip()
    run(python, "-I", "-c",
        "import escapement, sys; assert escapement.__version__ == sys.argv[1]; print(escapement.__file__)",
        python_version(version), env=environment)
    # Transforms capture Acquirium's installed distribution metadata. Install
    # the tested checkout without resolving its existing Escapement pin again.
    run("uv", "pip", "install", "--python", python, "--no-deps", "--editable", app, env=environment)
    environment["ESCAPEMENT_PYTHON"] = str(python)
    run(python, "-m", "pytest", "-q", "-rs", "-o", f"cache_dir={temp / 'pytest'}",
        "tests/unit", "tests/rehearse_layout8.py", "tests/rehearse_layout10.py", cwd=app, env=environment)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wheel", type=Path, help="test an existing wheel")
    parser.add_argument("--acquirium", type=Path, help="run Acquirium's tests and migration rehearsals")
    args = parser.parse_args()
    if args.acquirium and not args.wheel:
        parser.error("--acquirium requires the candidate --wheel")
    environment = os.environ.copy()
    for name in ("PYTHONPATH", "PYTHONHOME", "ESCAPEMENT_PYTHON", "VIRTUAL_ENV", "UV_PROJECT_ENVIRONMENT"):
        environment.pop(name, None)
    if args.wheel and not args.wheel.is_file():
        parser.error(f"wheel does not exist at {args.wheel}")
    with TemporaryDirectory(prefix="escapement-release-") as directory:
        temp = Path(directory)
        if args.acquirium:
            compatibility(args.wheel.resolve(), args.acquirium.resolve(), temp, environment)
        else:
            verify(args.wheel.resolve() if args.wheel else None, temp, environment)


if __name__ == "__main__":
    main()
