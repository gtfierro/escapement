"""Mirror the engine's provenance feed into an RDF graph: a reference adapter.

The engine records provenance in its own terms (`Engine.history`): one record
per epoch with the applied request frontier, any activated plan, and the
operators that ran. How to model that in RDF belongs to the integrator; this
adapter shows one vocabulary.

Replaying is harmless. Records are immutable and every IRI derives from their
content, so writing a record again adds nothing. The adapter keeps its cursor
in the graph and updates it with the records, so a store with transactions can
commit both together and resume from the cursor after a crash.
"""
from typing import Any
from urllib.parse import quote

from rdflib import RDF, Graph, Literal, Namespace, URIRef

SS = Namespace("urn:softsensor:")
CURSOR = SS["projection"]


def stream_node(stream: str) -> URIRef:
    # Acquirium stream references are IRIs; other IDs are escaped into one.
    if ":" in stream and not any(c.isspace() or c in '<>"{}|\\^`' for c in stream):
        return URIRef(stream)
    return SS[f"stream/{quote(stream, safe='')}"]


def operator_node(plan: URIRef, operator: str) -> URIRef:
    return URIRef(f"{plan}/operator/{quote(operator, safe='')}")


def declared_reads(plan: dict[str, Any], op: dict[str, Any]) -> set[str]:
    streams = set()
    for item in op["inputs"]:
        if item["kind"] == "streams":
            streams.update(item["streams"])
        else:
            streams.update(m["stream"] for m in plan["bindings"]["memberships"]
                           if (m["selection"], m["group"], m["role"])
                           == (item["selection"], item["group"], item["role"]))
    return streams


def add_activation(graph: Graph, epoch: int, activation: dict[str, Any]) -> URIRef:
    plan, node = activation["plan"], SS[f"plan/{activation['digest']}"]
    graph.add((node, RDF.type, SS.Plan))
    graph.add((node, SS.planId, Literal(plan["id"])))
    graph.add((node, SS.activatedAt, Literal(epoch)))
    for selection, revision in plan["bindings"]["selections"].items():
        resolution = URIRef(f"{node}/selection/{quote(selection, safe='')}")
        graph.add((node, SS.selection, resolution))
        graph.add((resolution, SS.handle, Literal(selection)))
        graph.add((resolution, SS.revision, Literal(revision)))
    for op in plan["operators"]:
        operator = operator_node(node, op["id"])
        graph.add((node, SS.operator, operator))
        graph.add((operator, SS.operatorId, Literal(op["id"])))
        graph.add((operator, SS.version, Literal(op["version"])))
        for stream in op["outputs"].values():
            graph.add((operator, SS.writesStream, stream_node(stream)))
        for stream in declared_reads(plan, op):
            graph.add((operator, SS.readsStream, stream_node(stream)))
    return node


def active_plan(graph: Graph, epoch: int) -> URIRef | None:
    """The plan most recently activated at or before `epoch`, from the graph."""
    activations = [(int(at), plan) for plan, at in graph.subject_objects(SS.activatedAt)
                   if int(at) <= epoch]
    return max(activations)[1] if activations else None


def add_record(graph: Graph, record: dict[str, Any]) -> None:
    epoch = record["epoch"]
    node = SS[f"epoch/{epoch}"]
    if record["activated"] is not None:
        add_activation(graph, epoch, record["activated"])
    graph.add((node, SS.epoch, Literal(epoch)))
    graph.add((node, SS.appliedThrough, Literal(record["applied_through"])))
    plan = active_plan(graph, epoch)
    if plan is not None:
        graph.add((node, SS.activePlan, plan))
    for run in record["executions"]:
        execution = URIRef(f"{node}/execution/{quote(run['operator'], safe='')}")
        graph.add((execution, SS.during, node))
        graph.add((execution, SS.ran, operator_node(plan, run["operator"])))
        graph.add((execution, SS.groups, Literal(run["groups"])))
        graph.add((execution, SS.changedRows, Literal(run["changed_rows"])))


def cursor(graph: Graph) -> int:
    value = graph.value(CURSOR, SS.projectedThrough)
    return 0 if value is None else int(value)


def mirror(engine: Any, graph: Graph, *, page: int = 100) -> int:
    """Copy every record after the graph's cursor; return the new cursor."""
    while records := engine.history(epoch=cursor(graph), limit=page):
        for record in records:
            add_record(graph, record)
        graph.set((CURSOR, SS.projectedThrough, Literal(records[-1]["epoch"])))
    return cursor(graph)
