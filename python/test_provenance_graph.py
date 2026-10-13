"""The reference RDF adapter mirrors history idempotently and answers queries."""
import unittest

from rdflib import Graph, Literal

from examples.provenance_graph import CURSOR, SS, cursor, mirror
from softsensor import Engine, FixedBucket, Mutation, Operator, Plan, Selection

MEAN = "urn:example:room-r-mean"


def plan(id, b_room):
    memberships = [{"selection": "temperature", "stream": f"urn:example:{sensor}",
                    "group": f"urn:example:{room}", "role": "temperature",
                    "valid_from": 0, "valid_to": None, "context": {}}
                   for sensor, room in (("A", "R"), ("B", b_room))]
    return Plan(id, {"selections": {"temperature": id}, "memberships": memberships}, [Operator(
        id="room-r-mean", inputs=[Selection("temperature", "urn:example:R", "temperature")],
        outputs={"mean": MEAN}, window=FixedBucket(300),
        function={"kind": "mean", "port": "mean", "per_stream": False},
    )])


class ProvenanceGraphTest(unittest.TestCase):
    def setUp(self):
        self.engine = Engine(":memory:")
        self.engine.activate("deploy", plan("G1", "R"))
        self.engine.ingest("gateway", "initial", [
            Mutation.put("urn:example:A", 10, 20), Mutation.put("urn:example:B", 20, 30)])
        self.engine.step()
        self.engine.ingest("gateway", "correct", [Mutation.put("urn:example:A", 10, 24)])
        self.engine.step()
        self.engine.activate("move-b", plan("G2", "S"))
        self.engine.step()

    def tearDown(self):
        self.engine.close()

    def test_paged_and_replayed_mirrors_are_identical(self):
        whole = Graph()
        self.assertEqual(mirror(self.engine, whole), 3)
        paged = Graph()
        mirror(self.engine, paged, page=1)
        self.assertEqual(set(paged), set(whole))
        # A crash before the cursor moved replays records the graph already has.
        replayed = Graph()
        mirror(self.engine, replayed)
        replayed.set((CURSOR, SS.projectedThrough, Literal(1)))
        mirror(self.engine, replayed)
        self.assertEqual(set(replayed), set(whole))
        self.engine.ingest("gateway", "later", [Mutation.put("urn:example:A", 310, 25)])
        self.engine.step()
        self.assertEqual(mirror(self.engine, whole), 4)
        self.assertEqual(cursor(whole), 4)

    def test_graph_answers_which_plan_and_run_changed_a_stream(self):
        graph = Graph()
        mirror(self.engine, graph)
        rows = graph.query(f"""
            PREFIX ss: <{SS}>
            SELECT ?epoch ?revision ?rows WHERE {{
                ?run ss:during ?at ; ss:ran ?operator ; ss:changedRows ?rows .
                ?at ss:epoch ?epoch ; ss:activePlan ?plan .
                ?plan ss:selection/ss:revision ?revision .
                ?operator ss:writesStream <{MEAN}> .
                FILTER(?rows > 0)
            }} ORDER BY ?epoch""")
        # Moving B out of room R in epoch 3 changed the mean under revision G2.
        self.assertEqual([(int(e), str(r), int(n)) for e, r, n in rows],
                         [(1, "G1", 1), (2, "G1", 2), (3, "G2", 2)])


if __name__ == "__main__":
    unittest.main()
