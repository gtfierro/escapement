import pathlib
import tempfile
import unittest

from client import Client


class ClientTest(unittest.TestCase):
    def test_receipts_queries_retry_and_reopen(self):
        with tempfile.TemporaryDirectory() as directory:
            database = pathlib.Path(directory) / "client.duckdb"
            mutation = {"op": "put", "key": {"stream": "urn:sensor:x", "time": 10},
                        "data": {"value": 20.0}}
            with Client(database) as client:
                receipt = client.ingest("source", "one", [mutation])
                self.assertEqual(client.snapshot()["epoch"], 0)
                client.step()
                self.assertEqual(client.snapshot()["applied"], receipt["sequence"])
                self.assertEqual(client.ingest("source", "one", [mutation]), receipt)
                self.assertIsNone(client.step())
            with Client(database) as client:
                snapshot = client.command("read_after", sequence=receipt["sequence"])
                self.assertEqual(snapshot["readings"][0]["data"]["value"], 20.0)
                with self.assertRaisesRegex(RuntimeError, "different content"):
                    client.ingest("source", "one", [])


if __name__ == "__main__":
    unittest.main()
