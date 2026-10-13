"""Resolve a selection from RDF metadata, as an integrator such as Acquirium would.

The engine never runs queries. A plan carries each selection handle's resolved
memberships; when metadata changes, the integrator resolves again and activates
a plan with the new memberships. This helper does that with rdflib and SPARQL.

The query must SELECT URI-valued ?stream and ?group and a ?role. Optional
?valid_from/?valid_to are integer UTC nanoseconds; any other bound variable
becomes transform-visible context.
"""
from typing import Any

from rdflib import BNode, Graph, URIRef

RESERVED = {"stream", "group", "role", "valid_from", "valid_to"}


def resolve_turtle(revision: str, selection: str, turtle: str, query: str,
                   default_valid_from: int) -> dict[str, Any]:
    """Return plan bindings: {"selections": {selection: revision}, "memberships": [...]}."""
    result = Graph().parse(data=turtle, format="turtle").query(query)
    if result.type != "SELECT":
        raise ValueError("selector must be SELECT")
    memberships = {}
    for row in result:
        values = {name: value for name, value in row.asdict().items() if value is not None}
        if any(isinstance(value, BNode) for value in values.values()):
            raise ValueError("selection results must not contain blank nodes")
        for name in ("stream", "group"):
            if not isinstance(values.get(name), URIRef):
                raise ValueError(f"{name} must be a stable URI")
        if "role" not in values:
            raise ValueError("missing role")
        valid_to = values.get("valid_to")
        membership = {
            "selection": selection,
            "stream": str(values["stream"]),
            "group": str(values["group"]),
            "role": str(values["role"]),
            "valid_from": int(values.get("valid_from", default_valid_from)),
            "valid_to": None if valid_to is None else int(valid_to),
            "context": {name: str(value) for name, value in values.items() if name not in RESERVED},
        }
        key = tuple(sorted((name, str(value)) for name, value in membership.items()))
        memberships[key] = membership
    return {"selections": {selection: revision},
            "memberships": [memberships[key] for key in sorted(memberships)]}
