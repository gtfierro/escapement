//! Canonical JSON encoding and decoding for plan definitions and rows.
//!
//! Explicit wire structs with `#[serde(deny_unknown_fields)]` define the stored
//! schema, while [`Canonical`] guarantees deterministic key ordering and compact
//! formatting across Rust and database JSON representations.

use crate::geometry::{Anchors, Body, Reach, Window};
use crate::plan::Json;
use crate::plan::model::{Function, Reads, RoleSpec, Template};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// JSON text in canonical form: object keys sorted by bytes, no
/// whitespace, strings and numbers as `serde_json` writes them. Equal
/// values have equal text, so the text can be compared and digested.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Canonical(String);

impl Canonical {
    /// The canonical form of `value`.
    pub fn new(value: &Json) -> Self {
        let mut out = Vec::new();
        write(&mut out, value);
        Self(String::from_utf8(out).expect("serde_json writes valid UTF-8"))
    }

    /// Parses JSON text in any form, such as a database returns it, and
    /// puts it in canonical form.
    pub fn parse(text: &str) -> Result<Self, DecodeError> {
        let value: Json =
            serde_json::from_str(text).map_err(|e| DecodeError::new("JSON text", e.to_string()))?;
        Ok(Self::new(&value))
    }

    /// The text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// The value.
    pub fn value(&self) -> Json {
        serde_json::from_str(&self.0).expect("canonical text is valid JSON")
    }
}

impl fmt::Debug for Canonical {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Display for Canonical {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

fn write(out: &mut Vec<u8>, value: &Json) {
    match value {
        Json::Object(map) => {
            // Sorted here: `serde_json`'s own order depends on a cargo
            // feature any crate in the build can turn on.
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_unstable();
            out.push(b'{');
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                serde_json::to_writer(&mut *out, key).expect("writing a JSON string");
                out.push(b':');
                write(out, &map[key]);
            }
            out.push(b'}');
        }
        Json::Array(items) => {
            out.push(b'[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                write(out, item);
            }
            out.push(b']');
        }
        scalar => serde_json::to_writer(out, scalar).expect("writing a JSON scalar"),
    }
}

/// Why stored rows could not be read back as a plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodeError {
    /// Where, such as "template tank_mean: window".
    pub field: String,
    /// What was wrong.
    pub message: String,
}

impl DecodeError {
    pub(crate) fn new(field: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            message: message.into(),
        }
    }

    /// The same error, inside `outer`.
    pub(crate) fn within(self, outer: &str) -> Self {
        Self {
            field: format!("{outer}: {}", self.field),
            ..self
        }
    }
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.field, self.message)
    }
}

impl std::error::Error for DecodeError {}

pub(crate) type Decoded<T> = Result<T, DecodeError>;

// Explicit wire structs matching the stored JSON format.

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct FunctionWire {
    module: String,
    name: String,
    digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mode: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum AnchorsWire {
    Instant {},
    Grid { origin: i64, step: i64 },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum BodyWire {
    Point,
    Bucket,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WindowWire {
    anchors: AnchorsWire,
    body: BodyWire,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum ReachWire {
    Span { before: i64, after: i64 },
    Latest { max_age: Option<i64> },
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReadsWire {
    Bound,
    OwnPorts(Vec<String>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RoleWire {
    reach: ReachWire,
    driving: bool,
    reads: ReadsWire,
}

/// A template's `freshness`, which plans before step 3 carried: every
/// instance was evaluated in epochs, or refreshed in the background. The
/// evaluator treats every instance alike, so it is read and ignored, and
/// never written.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FreshnessWire {
    Synchronous,
    Asynchronous,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TemplateWire {
    function: FunctionWire,
    window: WindowWire,
    roles: BTreeMap<String, RoleWire>,
    ports: Vec<String>,
    #[serde(rename = "freshness", default, skip_serializing)]
    _freshness: Option<FreshnessWire>,
}

fn to_function_wire(f: &Function) -> FunctionWire {
    FunctionWire {
        module: f.module.clone(),
        name: f.name.clone(),
        digest: f.digest.clone(),
        mode: None,
    }
}

fn to_window_wire(w: &Window) -> WindowWire {
    WindowWire {
        anchors: match w.anchors() {
            Anchors::Instant => AnchorsWire::Instant {},
            Anchors::Grid { origin, step } => AnchorsWire::Grid { origin, step },
        },
        body: match w.body_kind() {
            Body::Point => BodyWire::Point,
            Body::Bucket => BodyWire::Bucket,
        },
    }
}

fn to_role_wire(r: &RoleSpec) -> RoleWire {
    RoleWire {
        reach: match r.reach {
            Reach::Span { before, after } => ReachWire::Span { before, after },
            Reach::Latest { max_age } => ReachWire::Latest { max_age },
        },
        driving: r.driving,
        reads: match &r.reads {
            Reads::Bound => ReadsWire::Bound,
            Reads::OwnPorts(ports) => ReadsWire::OwnPorts(ports.iter().cloned().collect()),
        },
    }
}

fn unique_names(items: Vec<String>, what: &str) -> Decoded<BTreeSet<String>> {
    let n = items.len();
    let set: BTreeSet<String> = items.into_iter().collect();
    if set.len() != n {
        return Err(DecodeError::new(what, "repeated name"));
    }
    Ok(set)
}

fn from_function_wire(w: FunctionWire) -> Decoded<Function> {
    if let Some(mode) = w.mode
        && mode != "per_window"
    {
        return Err(DecodeError::new("function.mode", "expected \"per_window\""));
    }
    Ok(Function {
        module: w.module,
        name: w.name,
        digest: w.digest,
    })
}

fn from_window_wire(w: WindowWire) -> Decoded<Window> {
    let anchors = match w.anchors {
        AnchorsWire::Instant {} => Anchors::Instant,
        AnchorsWire::Grid { origin, step } => Anchors::Grid { origin, step },
    };
    let body = match w.body {
        BodyWire::Point => Body::Point,
        BodyWire::Bucket => Body::Bucket,
    };
    Window::new(anchors, body).map_err(|e| DecodeError::new("window", e.to_string()))
}

fn from_role_wire(w: RoleWire) -> Decoded<RoleSpec> {
    let reach = match w.reach {
        ReachWire::Span { before, after } => Reach::Span { before, after },
        ReachWire::Latest { max_age } => Reach::Latest { max_age },
    };
    let reads = match w.reads {
        ReadsWire::Bound => Reads::Bound,
        ReadsWire::OwnPorts(ports) => Reads::OwnPorts(unique_names(ports, "reads.own_ports")?),
    };
    Ok(RoleSpec {
        reach,
        driving: w.driving,
        reads,
    })
}

fn to_json<T: Serialize>(value: &T) -> Json {
    serde_json::to_value(value).expect("plan wire struct serializes to JSON")
}

pub(crate) fn function(f: &Function) -> Json {
    to_json(&to_function_wire(f))
}

pub(crate) fn window(w: &Window) -> Json {
    to_json(&to_window_wire(w))
}

pub(crate) fn roles(roles: &BTreeMap<String, RoleSpec>) -> Json {
    let wire: BTreeMap<&str, RoleWire> = roles
        .iter()
        .map(|(k, r)| (k.as_str(), to_role_wire(r)))
        .collect();
    to_json(&wire)
}

/// A template row's `definition`: everything but its id and annotations.
pub(crate) fn template(t: &Template) -> Json {
    to_json(&TemplateWire {
        function: to_function_wire(&t.function),
        window: to_window_wire(&t.window),
        roles: t
            .roles
            .iter()
            .map(|(k, r)| (k.clone(), to_role_wire(r)))
            .collect(),
        ports: t.ports.iter().cloned().collect(),
        _freshness: None,
    })
}

/// A template from its row's `definition` and `annotations`.
pub(crate) fn decode_template(definition: &Json, annotations: Json) -> Decoded<Template> {
    let w: TemplateWire = serde_json::from_value(definition.clone())
        .map_err(|e| DecodeError::new("definition", e.to_string()))?;
    let roles = w
        .roles
        .into_iter()
        .map(|(name, r)| {
            Ok((
                name.clone(),
                from_role_wire(r).map_err(|e| e.within(&format!("role {name:?}")))?,
            ))
        })
        .collect::<Decoded<_>>()?;
    Ok(Template {
        function: from_function_wire(w.function)?,
        window: from_window_wire(w.window)?,
        roles,
        ports: unique_names(w.ports, "ports")?,
        annotations,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_sorts_keys_at_every_depth_and_drops_whitespace() {
        let text = r#"{ "b": [ {"z": 1, "a": "x\"y"} ], "a": 1.5, "é": null }"#;
        assert_eq!(
            Canonical::parse(text).unwrap().as_str(),
            r#"{"a":1.5,"b":[{"a":"x\"y","z":1}],"é":null}"#
        );
    }

    #[test]
    fn golden_template_canonical_json_is_stable() {
        let t = Template {
            function: Function {
                module: "functions".into(),
                name: "mean".into(),
                digest: "abc".into(),
            },
            window: Window::buckets(0, 60).unwrap(),
            roles: [
                ("temp".into(), RoleSpec::span(10, 0)),
                ("prev".into(), RoleSpec::latest(None).own_ports(["mean"])),
            ]
            .into(),
            ports: ["mean".into()].into(),
            annotations: Json::Null,
        };
        let canonical = Canonical::new(&template(&t));
        assert_eq!(
            canonical.as_str(),
            concat!(
                r#"{"function":{"digest":"abc","module":"functions","name":"mean"},"#,
                r#""ports":["mean"],"#,
                r#""roles":{"#,
                r#""prev":{"driving":false,"reach":{"latest":{"max_age":null}},"reads":{"own_ports":["mean"]}},"#,
                r#""temp":{"driving":true,"reach":{"span":{"after":0,"before":10}},"reads":"bound"}"#,
                r#"},"#,
                r#""window":{"anchors":{"grid":{"origin":0,"step":60}},"body":"bucket"}}"#,
            )
        );
        assert_eq!(decode_template(&canonical.value(), Json::Null).unwrap(), t);
    }

    #[test]
    fn a_templates_freshness_is_read_and_ignored() {
        let t = Template {
            function: Function {
                module: "functions".into(),
                name: "mean".into(),
                digest: "abc".into(),
            },
            window: Window::buckets(0, 60).unwrap(),
            roles: [("temp".into(), RoleSpec::span(10, 0))].into(),
            ports: ["mean".into()].into(),
            annotations: Json::Null,
        };
        let written = template(&t);
        assert!(written.get("freshness").is_none(), "{written}");
        for freshness in ["synchronous", "asynchronous"] {
            let mut stored = written.clone();
            stored["freshness"] = json!(freshness);
            assert_eq!(decode_template(&stored, Json::Null).unwrap(), t);
        }
        let mut unknown = written;
        unknown["freshness"] = json!("eventually");
        assert!(decode_template(&unknown, Json::Null).is_err());
    }

    #[test]
    fn times_round_trip_exactly_and_floats_are_refused() {
        for t in [i64::MIN, -1, 0, i64::MAX] {
            let w = Window::grid_points(t, i64::MAX).unwrap();
            let text = Canonical::new(&window(&w));
            let decoded: WindowWire = serde_json::from_value(text.value()).unwrap();
            assert_eq!(from_window_wire(decoded).unwrap(), w);
        }
        let float = json!({"anchors": {"grid": {"origin": 0.5, "step": 1}}, "body": "point"});
        assert!(serde_json::from_value::<WindowWire>(float).is_err());
    }

    #[test]
    fn unknown_and_missing_fields_are_refused() {
        let extra =
            json!({"module": "m", "name": "f", "digest": "d", "mode": "per_window", "x": 1});
        let err = serde_json::from_value::<FunctionWire>(extra).unwrap_err();
        assert!(err.to_string().contains("x"), "{err}");
        let missing = json!({"module": "m", "name": "f", "mode": "per_window"});
        let err = serde_json::from_value::<FunctionWire>(missing).unwrap_err();
        assert!(err.to_string().contains("digest"), "{err}");
        let bad_mode = json!({"module": "m", "name": "f", "digest": "d", "mode": "vectorized"});
        let parsed: FunctionWire = serde_json::from_value(bad_mode).unwrap();
        assert!(from_function_wire(parsed).is_err());
    }

    #[test]
    fn a_window_geometry_refuses_is_refused() {
        let bucket = json!({"anchors": {"instant": {}}, "body": "bucket"});
        let parsed: WindowWire = serde_json::from_value(bucket).unwrap();
        assert_eq!(from_window_wire(parsed).unwrap_err().field, "window");
    }
}
