#![allow(dead_code)]
use escapement_core::*;
use oxigraph::{
    io::RdfFormat,
    model::Term,
    sparql::{QueryResults, SparqlEvaluator},
    store::Store,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

/// The interpreter `uv sync` puts in the repository's virtual environment.
pub fn venv_python() -> std::path::PathBuf {
    let venv = Path::new(env!("CARGO_MANIFEST_DIR")).join(".venv");
    if cfg!(windows) {
        venv.join("Scripts").join("python.exe")
    } else {
        venv.join("bin").join("python")
    }
}

pub const MINUTE: i64 = 60_000_000_000;
// Signed UTC nanoseconds: 600 minutes after Unix epoch = 1970-01-01 10:00 UTC.
// All demonstration readings fall into the five-minute [10:00, 10:05) bucket.
pub const BASE: i64 = 600 * MINUTE;
// Raw sensors and room identities come from the RDF fixture. Derived stream IDs
// are explicit, stable names and are uniquely owned by their producing operator.
pub const A: &str = "urn:example:A";
pub const B: &str = "urn:example:B";
pub const C: &str = "urn:example:C";
pub const ROOM_R: &str = "urn:example:R";
pub const ROOM_S: &str = "urn:example:S";
pub const R: &str = "urn:derived:R:mean";
pub const S: &str = "urn:derived:S:mean";
pub const RA: &str = "urn:derived:R:alarm";
pub const SA: &str = "urn:derived:S:alarm";
pub const TOTAL: &str = "urn:derived:building:sum";

pub const TURTLE: &str = include_str!("../../fixtures/building.ttl");
// The adapter converts query results into effective-time operator inputs.
// "temperature" is the role name the room operator declares in its input.
pub const QUERY: &str = "PREFIX brick: <https://brickschema.org/schema/Brick#>
SELECT ?stream ?group ?role WHERE {
    ?stream a brick:Temperature_Sensor ; brick:hasLocation ?group .
    BIND(\"temperature\" AS ?role)
}";

fn invalid(message: impl Into<String>) -> Error {
    Error::Invalid(message.into())
}

/// One row of a resolved metadata query: a stream placed in a group (here, a
/// room) with a role and a validity interval.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Placement {
    pub group: String,
    pub input: Input,
}

/// Resolve metadata the way an integrator would: run a SPARQL query and freeze
/// the rows. The core never sees the query, only the input lists built from it.
/// The query must SELECT URI-valued ?stream and ?group and a ?role. Optional
/// ?valid_from/?valid_to are integer UTC nanoseconds; other variables become
/// transform-visible context.
pub fn resolve_turtle(
    turtle: &str,
    query: &str,
    default_valid_from: i64,
) -> Result<Vec<Placement>> {
    let store = Store::new().map_err(|e| invalid(e.to_string()))?;
    store
        .load_from_reader(RdfFormat::Turtle, turtle.as_bytes())
        .map_err(|e| invalid(e.to_string()))?;
    let prepared = SparqlEvaluator::new()
        .parse_query(query)
        .map_err(|e| invalid(e.to_string()))?;
    let QueryResults::Solutions(solutions) = prepared
        .on_store(&store)
        .execute()
        .map_err(|e| invalid(e.to_string()))?
    else {
        return Err(invalid("selector must be SELECT"));
    };
    let mut placements = BTreeSet::new();
    for solution in solutions {
        let row = solution.map_err(|e| invalid(e.to_string()))?;
        let uri = |name| -> Result<String> {
            match row.get(name) {
                Some(Term::NamedNode(n)) => Ok(n.as_str().to_owned()),
                _ => Err(invalid(format!("{name} must be a stable URI"))),
            }
        };
        let text = |name| -> Result<Option<String>> {
            match row.get(name) {
                None => Ok(None),
                Some(Term::Literal(v)) => Ok(Some(v.value().to_owned())),
                Some(Term::NamedNode(v)) => Ok(Some(v.as_str().to_owned())),
                _ => Err(invalid(format!("blank node in {name}"))),
            }
        };
        let number = |name| -> Result<Option<i64>> {
            text(name)?
                .map(|v| {
                    v.parse()
                        .map_err(|_| invalid(format!("{name} must be integer nanoseconds")))
                })
                .transpose()
        };
        let mut context = BTreeMap::new();
        for (variable, _) in row.iter() {
            let name = variable.as_str();
            if !["stream", "group", "role", "valid_from", "valid_to"].contains(&name)
                && let Some(value) = text(name)?
            {
                context.insert(name.to_owned(), value);
            }
        }
        placements.insert(Placement {
            group: uri("group")?,
            input: Input {
                stream: uri("stream")?,
                role: text("role")?.ok_or_else(|| invalid("missing role"))?,
                valid_from: number("valid_from")?.unwrap_or(default_valid_from),
                valid_to: number("valid_to")?,
                context,
            },
        });
    }
    Ok(placements.into_iter().collect())
}

/// The input list of one room's operator: every placement in that room.
pub fn room_inputs(placements: &[Placement], room: &str) -> Vec<Input> {
    placements
        .iter()
        .filter(|p| p.group == room)
        .map(|p| p.input.clone())
        .collect()
}

/// Replace the room operators' inputs with a new resolution of the metadata.
pub fn rebind(plan: &mut Plan, placements: &[Placement]) {
    for op in &mut plan.operators {
        let room = match op.id.as_str() {
            "R-mean" => ROOM_R,
            "S-mean" => ROOM_S,
            _ => continue,
        };
        op.inputs = room_inputs(placements, room);
    }
}

pub fn plan(python: bool) -> Plan {
    // BASE is the assumed validity start of these inputs. Changing them with
    // the same validity start explicitly repairs historical buckets.
    let placements = resolve_turtle(TURTLE, QUERY, BASE).unwrap();
    let code = Path::new(env!("CARGO_MANIFEST_DIR")).join("python/transforms.py");
    let hash = artifact_digest(&std::fs::read(&code).unwrap());
    // The module digest freezes the implementation; editing it requires a new
    // operator version/declaration. Tests can select equivalent native functions.
    let function = |entry: &str, native: Function| {
        if python {
            Function::Python {
                path: code.to_string_lossy().into_owned(),
                sha256: hash.clone(),
                entrypoint: entry.into(),
                batch: false,
                sequential: false,
            }
        } else {
            native
        }
    };
    // Each room is a separate instance of the same function, with the room's
    // sensors as its inputs; a fixed bucket emits at its start (10:00 here).
    let mean = |id: &str, room: &str, stream: &str| Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs: room_inputs(&placements, room),
        outputs: BTreeMap::from([("mean".into(), stream.into())]),
        window: Window::Fixed {
            width_ns: 5 * MINUTE,
            origin_ns: 0,
        },
        function: function(
            "room_mean",
            Function::Mean {
                port: "mean".into(),
                per_stream: true,
            },
        ),
    };
    // Directly naming a derived input creates a dependency on that stream's
    // producer. Pointwise evaluation preserves the upstream bucket timestamp.
    let alarm = |id: &str, input: &str, output: &str| Operator {
        id: id.into(),
        version: "1".into(),
        parameters: BTreeMap::new(),
        cached: None,
        as_of: BTreeMap::new(),
        inputs: vec![Input::new(input, "mean")],
        outputs: BTreeMap::from([("alarm".into(), output.into())]),
        window: Window::Pointwise,
        function: function(
            "alarm",
            Function::Threshold {
                port: "alarm".into(),
                above: 25.0,
            },
        ),
    };
    // R-mean --> R-alarm       S-mean --> S-alarm
    //    \                       /
    //     +------> building <---+
    // Both means can execute concurrently; building waits for their completion.
    // The scheduler infers edges from declared stream ownership, not Vec order.
    Plan {
        id: "P1".into(),
        operators: vec![
            mean("R-mean", ROOM_R, R),
            mean("S-mean", ROOM_S, S),
            alarm("R-alarm", R, RA),
            alarm("S-alarm", S, SA),
            Operator {
                id: "building".into(),
                version: "1".into(),
                parameters: BTreeMap::new(),
                cached: None,
                as_of: BTreeMap::new(),
                inputs: vec![Input::new(R, "rooms"), Input::new(S, "rooms")],
                outputs: BTreeMap::from([("total".into(), TOTAL.into())]),
                window: Window::Pointwise,
                function: function(
                    "building_sum",
                    Function::Sum {
                        port: "total".into(),
                    },
                ),
            },
        ],
    }
}

pub fn put(stream: &str, minute: i64, value: impl Into<Scalar>) -> Mutation {
    // `minute` is relative to BASE; sample key defaults to zero. Using the same
    // stream/time/sample key again changes the existing logical observation.
    Mutation::Put {
        key: Key::new(stream, BASE + minute * MINUTE),
        data: Value::new(value),
    }
}
pub fn delete(stream: &str, minute: i64) -> Mutation {
    Mutation::Delete {
        key: Key::new(stream, BASE + minute * MINUTE),
    }
}
pub fn ingest(engine: &Engine, id: &str, mutations: Vec<Mutation>) -> Receipt {
    engine
        .submit("sensors", id, Request::Mutations { mutations })
        .unwrap()
}
pub fn value(snapshot: &Snapshot, stream: &str) -> Option<f64> {
    // Every derived result in this fixture is anchored at bucket start, sample 0.
    snapshot
        .get(&Key::new(stream, BASE))
        .unwrap()
        .and_then(|r| r.data.value.number())
}

pub fn graph_without_b(mut plan: Plan) -> Plan {
    plan.id = "P2".into();
    // Re-resolve the actual RDF snapshot to show metadata-driven repair.
    let turtle = TURTLE.replace(
        "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:R .",
        "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:S .",
    );
    rebind(&mut plan, &resolve_turtle(&turtle, QUERY, BASE).unwrap());
    // B now contributes to S. Effective-time repair also removes its earlier
    // contribution to R's existing 10:00 bucket; new readings are not required.
    plan
}
