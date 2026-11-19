"""Minimal synchronous Python client for the local JSON-lines command driver."""
import json
import os
import subprocess


class Client:
    def __init__(self, database, binary=None, python=None):
        # ESCAPEMENT_BIN names a different build, e.g. target/release/escapement.
        binary = binary or os.environ.get("ESCAPEMENT_BIN", "target/debug/escapement")
        self.process = subprocess.Popen(
            [str(binary), str(database)] + ([str(python)] if python else []),
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
        )

    def command(self, command, **arguments):
        self.process.stdin.write(json.dumps({"command": command, **arguments}, allow_nan=False) + "\n")
        self.process.stdin.flush()
        line = self.process.stdout.readline()
        if not line:
            raise RuntimeError(f"engine exited: {self.process.poll()}")
        response = json.loads(line)
        if not response["ok"]:
            raise RuntimeError(response["error"])
        return response["result"]

    def ingest(self, source, request_id, mutations):
        return self.command("submit", source=source, request_id=request_id,
                            request={"kind": "mutations", "mutations": mutations})

    def activate(self, request_id, plan):
        return self.command("submit", source="admin", request_id=request_id,
                            request={"kind": "activate", "plan": plan})

    def step(self):
        return self.command("step")

    def snapshot(self):
        return self.command("snapshot")

    def close(self):
        self.process.stdin.close()
        self.process.wait(timeout=5)
        self.process.stdout.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()
