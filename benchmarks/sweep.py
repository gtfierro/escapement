"""Run each sweep case in a fresh process; continue and report failed cases."""
import argparse
from pathlib import Path
import subprocess
import sys

from .config import Config, load


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--dimension", choices=Config.__dataclass_fields__, required=True)
    parser.add_argument("--values", required=True, help="Comma-separated TOML values")
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--set", action="append", default=[])
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("repeats must be positive")
    values = args.values.split(",")
    # Validate the whole sweep before creating any result folders. The swept
    # dimension takes precedence over shared overrides for each case.
    for literal in values:
        load(args.config, [*args.set, f"{args.dimension}={literal}"])
    args.output.mkdir(parents=True, exist_ok=False)
    failed = False
    for index, literal in enumerate(values):
        for repeat in range(args.repeats):
            output = args.output / f"case-{index:03d}-repeat-{repeat:02d}"
            command = [sys.executable, "-m", "benchmarks.run", "--config", str(args.config),
                       "--output", str(output)]
            for override in args.set:
                command.extend(["--set", override])
            command.extend(["--set", f"{args.dimension}={literal}"])
            result = subprocess.run(command, check=False)
            failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
