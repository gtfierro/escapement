"""Regression checks for the release handoff without contacting either registry."""

from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from release_bundle import WHEEL_PLATFORMS

SCRIPT = Path(__file__).with_name("release_bundle.py")


class ReleaseBundle(unittest.TestCase):
    def run_bundle(self, operation, **options):
        flags = [item for key, value in options.items() for item in (f"--{key}", value)]
        return subprocess.run([sys.executable, SCRIPT, operation, self.root, *flags],
                              capture_output=True, text=True)

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.dist = self.root / "dist"
        self.dist.mkdir()
        self.names = [
            *(f"escapement_db-0.5.0a4-cp311-abi3-{platform}.whl" for platform in WHEEL_PLATFORMS),
            "escapement_db-0.5.0a4.tar.gz",
        ]
        for name in self.names:
            (self.dist / name).write_text(name)
        (self.root / "release-notes.md").write_text("Release notes")

    def assemble(self):
        created = self.run_bundle("create", commit="abc", version="0.5.0-alpha.4")
        self.assertEqual(created.returncode, 0, created.stderr)

    def test_success_and_changed_distribution(self):
        self.assemble()
        verified = self.run_bundle("verify", commit="abc")
        self.assertEqual(verified.returncode, 0, verified.stderr)
        (self.dist / self.names[0]).write_bytes(b"changed")
        self.assertIn("hashes differ", self.run_bundle("verify", commit="abc").stderr)

    def test_foreign_commit_and_changed_release_notes(self):
        self.assemble()
        self.assertIn("source commit", self.run_bundle("verify", commit="def").stderr)
        (self.root / "release-notes.md").write_text("Changed")
        self.assertIn("source commit or notes", self.run_bundle("verify", commit="abc").stderr)

    def test_incomplete_and_extra_distributions(self):
        (self.dist / self.names[0]).unlink()
        missing = self.run_bundle("create", commit="abc", version="0.5.0-alpha.4")
        self.assertIn(self.names[0], missing.stderr)
        (self.dist / self.names[0]).touch()
        self.assemble()
        (self.dist / "extra.whl").touch()
        self.assertIn("unexpected ['extra.whl']", self.run_bundle("verify", commit="abc").stderr)


if __name__ == "__main__":
    unittest.main()
