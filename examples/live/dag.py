"""Define the dataflow and resolve its inputs from real RDF/SPARQL results."""
import hashlib
from pathlib import Path

from softsensor import FixedBucket, Operator, Plan, Pointwise, PythonFunction, Selection, Streams

from ..rdf_selection import resolve_turtle

DIRECTORY = Path(__file__).resolve().parent
WINDOW_NS = 10_000_000_000  # Ten-second UTC buckets for a visible live demo.
ROOM_R = "urn:demo:room_r"
ROOM_S = "urn:demo:room_s"
BUILDING = "urn:demo:building"
ROOM_R_MEAN = "urn:demo:derived:room-r-mean"
ROOM_S_MEAN = "urn:demo:derived:room-s-mean"
HOTTEST_ROOM = "urn:demo:derived:hottest-room"
HIGH_TEMPERATURE_ALARM = "urn:demo:derived:high-temperature-alarm"

QUERY = """
PREFIX ex: <urn:demo:>
PREFIX brick: <https://brickschema.org/schema/Brick#>
PREFIX ref: <https://brickschema.org/schema/Brick/ref#>
SELECT ?stream ?group ?role WHERE {
    {
        ?point a brick:Temperature_Sensor ; brick:hasLocation ?group .
        BIND("temperature" AS ?role)
    }
    UNION
    {
        ?point a ex:RoomMean ; brick:hasLocation ?room .
        ?room brick:isPartOf ?group .
        BIND("mean" AS ?role)
    }
    ?point ref:hasExternalReference ?stream .
}
"""


def build_plan(metadata: str) -> Plan:
    # Actually execute SPARQL against Turtle. Content-based IDs make repeated
    # deployments of the same metadata safe across restarts.
    revision = hashlib.sha256(metadata.encode()).hexdigest()
    bindings = resolve_turtle(revision, "room-streams", metadata, QUERY, 0)
    module = DIRECTORY / "transforms.py"
    mean_function = PythonFunction.from_file(module, "mean_temperature")
    hottest_function = PythonFunction.from_file(module, "hottest_room")
    alarm_function = PythonFunction.from_file(module, "high_temperature_alarm")

    # Two independent branches: all observations selected for each room in the
    # ten-second bucket contribute to its mean. These can execute in parallel.
    room_r_mean = Operator(
        id="room-r-mean",
        inputs=[Selection(selection="room-streams", group=ROOM_R, role="temperature")],
        outputs={"mean": ROOM_R_MEAN},
        window=FixedBucket(width_ns=WINDOW_NS),
        function=mean_function,
    )
    room_s_mean = Operator(
        id="room-s-mean",
        inputs=[Selection(selection="room-streams", group=ROOM_S, role="temperature")],
        outputs={"mean": ROOM_S_MEAN},
        window=FixedBucket(width_ns=WINDOW_NS),
        function=mean_function,
    )

    # Metadata selects derived streams too. Their declared ownership creates
    # dependency edges, so this join waits for both room-mean operators.
    hottest = Operator(
        id="hottest-room",
        inputs=[Selection(selection="room-streams", group=BUILDING, role="mean")],
        outputs={"hottest": HOTTEST_ROOM},
        window=Pointwise(),
        function=hottest_function,
    )

    # Direct references also create edges: hottest-room -> alarm. Pointwise
    # evaluation preserves the upstream bucket timestamp.
    alarm = Operator(
        id="high-temperature-alarm",
        inputs=[Streams(role="hottest", streams=[HOTTEST_ROOM])],
        outputs={"alarm": HIGH_TEMPERATURE_ALARM},
        window=Pointwise(),
        function=alarm_function,
    )
    return Plan(
        id=f"live-{revision}",
        bindings=bindings,
        operators=[room_r_mean, room_s_mean, hottest, alarm],
    )
