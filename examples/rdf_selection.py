"""Build operator input lists from RDF metadata, as an integrator such as Acquirium would.

The engine never runs queries. Each operator carries its own list of inputs;
when metadata changes, the integrator builds the lists again and activates a
plan with them. This helper does that with rdflib and SPARQL.

The query must SELECT URI-valued ?stream and ?group and a ?role. ?group says
which operator instance the stream feeds, for example which room. Optional
?valid_from/?valid_to are integer UTC nanoseconds; any other bound variable
becomes transform-visible context.
"""
from rdflib import BNode, Graph, URIRef

from escapement import Input

RESERVED = {"stream", "group", "role", "valid_from", "valid_to"}


def resolve_turtle(turtle: str, query: str, default_valid_from: int) -> dict[str, list[Input]]:
    """Return each group's input list, e.g. {"urn:room:r": [Input(...), ...]}."""
    result = Graph().parse(data=turtle, format="turtle").query(query)
    if result.type != "SELECT":
        raise ValueError("query must be SELECT")
    groups: dict[str, dict[tuple, Input]] = {}
    for row in result:
        values = {name: value for name, value in row.asdict().items() if value is not None}
        if any(isinstance(value, BNode) for value in values.values()):
            raise ValueError("query results must not contain blank nodes")
        for name in ("stream", "group"):
            if not isinstance(values.get(name), URIRef):
                raise ValueError(f"{name} must be a stable URI")
        if "role" not in values:
            raise ValueError("missing role")
        valid_to = values.get("valid_to")
        item = Input(
            stream=str(values["stream"]),
            role=str(values["role"]),
            valid_from=int(values.get("valid_from", default_valid_from)),
            valid_to=None if valid_to is None else int(valid_to),
            context={name: str(value) for name, value in values.items() if name not in RESERVED},
        )
        # The same row may come back more than once; keep one, in a stable order.
        key = (item.stream, item.role, item.valid_from, item.valid_to, sorted(item.context.items()))
        groups.setdefault(str(values["group"]), {})[repr(key)] = item
    return {group: [inputs[key] for key in sorted(inputs)] for group, inputs in sorted(groups.items())}
