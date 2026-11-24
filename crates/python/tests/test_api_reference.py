"""The committed Python API reference matches the package's docstrings."""

from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[3]


def test_api_reference_is_current():
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "python_api.py"), "--check"],
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
