"""Compile trusted Acquirium scripts for a separate batched replay.

The recorded Python modules pin their adapter. Rebuild wrappers under the
candidate runtime, including scalar energy calculations. Keep the original
plan topology and historical annotations, and record both module identities.
"""

from importlib.util import module_from_spec, spec_from_file_location
import json

from evidence import file_hash
from inputs import PLANS, require


# SHA-256 of the identical energy.py source embedded in both archived wrappers.
ENERGY = "87700f815a595987e90d0a5c9c265e72dbe24e95f1e339b29ce8f7c62cd8399a"


def declarations(directory):
    """Execute only the requested local scripts, never code from the plan JSON."""
    for name in ("hourly_outliers", "interpolated_outliers", "energy"):
        path = directory / f"{name}.py"
        digest = file_hash(path)
        if name == "energy":
            require(digest == ENERGY, "energy source differs from the archived calculations")
        spec = spec_from_file_location(name, path)
        module = module_from_spec(spec)
        spec.loader.exec_module(module)
        transforms = module.transforms if name == "energy" else [getattr(module, name)]
        for transform in transforms:
            yield transform.declaration(), digest, name != "energy"


def prepare(directory):
    """Check the two plans before ingest and return their in-memory replacements."""
    from acquirium.transforms import Transforms, _window_and_roles

    compiler = Transforms(None, None, None)
    compiled = {}
    for declaration, digest, batch in declarations(directory):
        name = declaration.name
        require(name not in compiled, f"duplicate calculation {name}")
        function, (wrapper,), runtime = compiler._function(declaration, None, None)
        # Loading the captured code also exercises the recorded runtime check.
        namespace = {"__name__": function["module"]}
        exec(wrapper[-1], namespace)
        hook = getattr(namespace[function["name"]], "__escapement_batch__", None)
        require(callable(hook) == batch, f"unexpected batch dispatch for {name}")
        window, roles = _window_and_roles(declaration)
        contract = dict(window=window, roles=roles, ports=sorted(declaration.outputs))
        evidence = dict(source=digest, effective=function["digest"], batch=batch, runtime=runtime)
        compiled[name] = contract, function, wrapper, evidence

    plans, manifest = {}, {}
    for name in ("active", "candidate"):
        path = PLANS / f"{name}.json"
        plan = json.loads(path.read_text())
        wrappers = {}
        for template in plan["templates"]:
            key = template["id"]
            require(key in compiled, f"unexpected template {key}")
            contract, function, wrapper, evidence = compiled.pop(key)
            definition = template["definition"]
            require(all(definition[k] == v for k, v in contract.items()), f"changed contract for {key}")
            manifest[key] = dict(archived=definition["function"]["digest"], **evidence)
            definition["function"] = function
            wrappers[function["digest"]] = wrapper
        plans[name] = plan, list(wrappers.values()), file_hash(path)
    require(not compiled, f"unused calculations {sorted(compiled)}")
    return plans, manifest
