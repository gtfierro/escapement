#![allow(dead_code)]
use softsensor_core::*;
use std::{collections::BTreeMap, path::Path};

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
// The adapter converts query results into effective-time Membership rows.
// "temperature" is the role name the room operator declares in its input.
pub const QUERY: &str = "PREFIX brick: <https://brickschema.org/schema/Brick#>
SELECT ?stream ?group ?role WHERE {
    ?stream a brick:Temperature_Sensor ; brick:hasLocation ?group .
    BIND(\"temperature\" AS ?role)
}";

pub fn plan(python: bool) -> Plan {
    // BASE is the assumed validity start of this graph snapshot. Changing the
    // graph with the same validity start explicitly repairs historical buckets.
    let graph = graph::resolve_turtle("G1", "room-temperature", TURTLE, QUERY, BASE).unwrap();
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
            }
        } else {
            native
        }
    };
    // Each room is a separate instance of the same function. Selection resolves
    // its raw sensor inputs; a fixed bucket emits at its start (10:00 here).
    let mean = |id: &str, group: &str, stream: &str| Operator {
        id: id.into(),
        version: "1".into(),
        inputs: vec![Input::Selection {
            selection: "room-temperature".into(),
            group: group.into(),
            role: "temperature".into(),
        }],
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
        inputs: vec![Input::Streams {
            role: "mean".into(),
            streams: vec![input.into()],
        }],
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
        graph,
        operators: vec![
            mean("R-mean", ROOM_R, R),
            mean("S-mean", ROOM_S, S),
            alarm("R-alarm", R, RA),
            alarm("S-alarm", S, SA),
            Operator {
                id: "building".into(),
                version: "1".into(),
                inputs: vec![Input::Streams {
                    role: "rooms".into(),
                    streams: vec![R.into(), S.into()],
                }],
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

pub fn put(stream: &str, minute: i64, value: f64) -> Mutation {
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
    snapshot.get(&Key::new(stream, BASE)).map(|r| r.data.value)
}

pub fn graph_without_b(mut plan: Plan) -> Plan {
    plan.id = "P2".into();
    // Re-resolve the actual RDF snapshot to show metadata-driven repair.
    let turtle = TURTLE.replace(
        "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:R .",
        "ex:B a brick:Temperature_Sensor ; brick:hasLocation ex:S .",
    );
    plan.graph = graph::resolve_turtle("G2", "room-temperature", &turtle, QUERY, BASE).unwrap();
    // B now contributes to S. Effective-time repair also removes its earlier
    // contribution to R's existing 10:00 bucket; new readings are not required.
    plan
}
