//! The canonical JSON of definitions and rows, and decoding it.
//!
//! Written by hand rather than with `serde` derives, so that the stored form
//! is stated here and cannot change with a derive's defaults.

use crate::geometry::{Anchors, Body, Reach, Window};
use crate::plan::model::{Freshness, Function, Reads, RoleSpec, Template};
use crate::plan::{Json, Object};
use serde_json::json;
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

// Encoding.

pub(crate) fn function(f: &Function) -> Json {
    json!({
        "module": f.module,
        "name": f.name,
        "digest": f.digest,
    })
}

pub(crate) fn window(w: &Window) -> Json {
    let anchors = match w.anchors() {
        Anchors::Instant => json!({"instant": {}}),
        Anchors::Grid { origin, step } => json!({"grid": {"origin": origin, "step": step}}),
    };
    let body = match w.body_kind() {
        Body::Point => "point",
        Body::Bucket => "bucket",
    };
    json!({"anchors": anchors, "body": body})
}

pub(crate) fn role(r: &RoleSpec) -> Json {
    let reach = match r.reach {
        Reach::Span { before, after } => json!({"span": {"before": before, "after": after}}),
        Reach::Latest { max_age } => json!({"latest": {"max_age": max_age}}),
    };
    let reads = match &r.reads {
        Reads::Bound => json!("bound"),
        Reads::OwnPorts(ports) => json!({"own_ports": ports}),
    };
    json!({"reach": reach, "driving": r.driving, "reads": reads})
}

pub(crate) fn roles(roles: &BTreeMap<String, RoleSpec>) -> Json {
    Json::Object(roles.iter().map(|(k, r)| (k.clone(), role(r))).collect())
}

fn freshness(f: Freshness) -> Json {
    json!(match f {
        Freshness::Synchronous => "synchronous",
        Freshness::Asynchronous => "asynchronous",
    })
}

/// A template row's `definition`: everything but its id and annotations.
pub(crate) fn template(t: &Template) -> Json {
    json!({
        "function": function(&t.function),
        "window": window(&t.window),
        "roles": roles(&t.roles),
        "ports": t.ports,
        "freshness": freshness(t.freshness),
    })
}

// Decoding. Each refuses unknown and missing fields.

fn object<'a>(value: &'a Json, keys: &[&str], what: &str) -> Decoded<&'a Object> {
    let map = value
        .as_object()
        .ok_or_else(|| DecodeError::new(what, "expected an object"))?;
    if let Some(extra) = map.keys().find(|k| !keys.contains(&k.as_str())) {
        return Err(DecodeError::new(what, format!("unknown field {extra:?}")));
    }
    if let Some(missing) = keys.iter().find(|k| !map.contains_key(**k)) {
        return Err(DecodeError::new(what, format!("missing field {missing:?}")));
    }
    Ok(map)
}

/// An object with exactly one key, as the enums with fields are written.
fn variant<'a>(value: &'a Json, what: &str) -> Decoded<(&'a str, &'a Json)> {
    match value.as_object() {
        Some(map) if map.len() == 1 => {
            let (k, v) = map.iter().next().expect("one entry");
            Ok((k.as_str(), v))
        }
        _ => Err(DecodeError::new(what, "expected an object with one key")),
    }
}

pub(crate) fn string(value: &Json, what: &str) -> Decoded<String> {
    value
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| DecodeError::new(what, "expected a string"))
}

fn integer(value: &Json, what: &str) -> Decoded<i64> {
    value
        .as_i64()
        .ok_or_else(|| DecodeError::new(what, "expected an integer that fits in 64 bits"))
}

fn boolean(value: &Json, what: &str) -> Decoded<bool> {
    value
        .as_bool()
        .ok_or_else(|| DecodeError::new(what, "expected true or false"))
}

pub(crate) fn strings(value: &Json, what: &str) -> Decoded<BTreeSet<String>> {
    let items = value
        .as_array()
        .ok_or_else(|| DecodeError::new(what, "expected an array"))?;
    let set: BTreeSet<String> = items
        .iter()
        .map(|v| string(v, what))
        .collect::<Decoded<_>>()?;
    if set.len() != items.len() {
        return Err(DecodeError::new(what, "repeated name"));
    }
    Ok(set)
}

fn decode_function(value: &Json) -> Decoded<Function> {
    let map = value
        .as_object()
        .ok_or_else(|| DecodeError::new("function", "expected an object"))?;
    for key in map.keys() {
        if !matches!(key.as_str(), "module" | "name" | "digest" | "mode") {
            return Err(DecodeError::new(
                "function",
                format!("unknown field {key:?}"),
            ));
        }
    }
    for req in ["module", "name", "digest"] {
        if !map.contains_key(req) {
            return Err(DecodeError::new(
                "function",
                format!("missing field {req:?}"),
            ));
        }
    }
    if let Some(mode) = map.get("mode")
        && mode.as_str() != Some("per_window")
    {
        return Err(DecodeError::new("function.mode", "expected \"per_window\""));
    }
    Ok(Function {
        module: string(&map["module"], "function.module")?,
        name: string(&map["name"], "function.name")?,
        digest: string(&map["digest"], "function.digest")?,
    })
}

fn decode_window(value: &Json) -> Decoded<Window> {
    let m = object(value, &["anchors", "body"], "window")?;
    let anchors = match variant(&m["anchors"], "window.anchors")? {
        ("instant", v) => {
            object(v, &[], "window.anchors.instant")?;
            Anchors::Instant
        }
        ("grid", v) => {
            let g = object(v, &["origin", "step"], "window.anchors.grid")?;
            Anchors::Grid {
                origin: integer(&g["origin"], "window.anchors.grid.origin")?,
                step: integer(&g["step"], "window.anchors.grid.step")?,
            }
        }
        (other, _) => {
            return Err(DecodeError::new(
                "window.anchors",
                format!("unknown anchors {other:?}"),
            ));
        }
    };
    let body = match m["body"].as_str() {
        Some("point") => Body::Point,
        Some("bucket") => Body::Bucket,
        _ => {
            return Err(DecodeError::new(
                "window.body",
                "expected \"point\" or \"bucket\"",
            ));
        }
    };
    Window::new(anchors, body).map_err(|e| DecodeError::new("window", e.to_string()))
}

fn decode_role(value: &Json) -> Decoded<RoleSpec> {
    let m = object(value, &["reach", "driving", "reads"], "role")?;
    let reach = match variant(&m["reach"], "reach")? {
        ("span", v) => {
            let s = object(v, &["before", "after"], "reach.span")?;
            Reach::Span {
                before: integer(&s["before"], "reach.span.before")?,
                after: integer(&s["after"], "reach.span.after")?,
            }
        }
        ("latest", v) => {
            let l = object(v, &["max_age"], "reach.latest")?;
            Reach::Latest {
                max_age: match &l["max_age"] {
                    Json::Null => None,
                    age => Some(integer(age, "reach.latest.max_age")?),
                },
            }
        }
        (other, _) => {
            return Err(DecodeError::new(
                "reach",
                format!("unknown reach {other:?}"),
            ));
        }
    };
    let reads = match &m["reads"] {
        Json::String(s) if s == "bound" => Reads::Bound,
        other => match variant(other, "reads")? {
            ("own_ports", ports) => Reads::OwnPorts(strings(ports, "reads.own_ports")?),
            _ => {
                return Err(DecodeError::new(
                    "reads",
                    "expected \"bound\" or {\"own_ports\": [...]}",
                ));
            }
        },
    };
    Ok(RoleSpec {
        reach,
        driving: boolean(&m["driving"], "driving")?,
        reads,
    })
}

/// A template from its row's `definition` and `annotations`.
pub(crate) fn decode_template(definition: &Json, annotations: Json) -> Decoded<Template> {
    let m = object(
        definition,
        &["function", "window", "roles", "ports", "freshness"],
        "definition",
    )?;
    let roles = m["roles"]
        .as_object()
        .ok_or_else(|| DecodeError::new("roles", "expected an object"))?
        .iter()
        .map(|(name, r)| {
            Ok((
                name.clone(),
                decode_role(r).map_err(|e| e.within(&format!("role {name:?}")))?,
            ))
        })
        .collect::<Decoded<_>>()?;
    Ok(Template {
        function: decode_function(&m["function"])?,
        window: decode_window(&m["window"])?,
        roles,
        ports: strings(&m["ports"], "ports")?,
        freshness: match m["freshness"].as_str() {
            Some("synchronous") => Freshness::Synchronous,
            Some("asynchronous") => Freshness::Asynchronous,
            _ => {
                return Err(DecodeError::new(
                    "freshness",
                    "expected \"synchronous\" or \"asynchronous\"",
                ));
            }
        },
        annotations,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_sorts_keys_at_every_depth_and_drops_whitespace() {
        let text = r#"{ "b": [ {"z": 1, "a": "x\"y"} ], "a": 1.5, "é": null }"#;
        assert_eq!(
            Canonical::parse(text).unwrap().as_str(),
            r#"{"a":1.5,"b":[{"a":"x\"y","z":1}],"é":null}"#
        );
    }

    #[test]
    fn times_round_trip_exactly_and_floats_are_refused() {
        for t in [i64::MIN, -1, 0, i64::MAX] {
            let w = Window::grid_points(t, i64::MAX).unwrap();
            let text = Canonical::new(&window(&w));
            assert_eq!(decode_window(&text.value()).unwrap(), w);
        }
        let float = json!({"anchors": {"grid": {"origin": 0.5, "step": 1}}, "body": "point"});
        let error = decode_window(&float).unwrap_err();
        assert_eq!(error.field, "window.anchors.grid.origin");
    }

    #[test]
    fn unknown_and_missing_fields_are_refused() {
        let extra =
            json!({"module": "m", "name": "f", "digest": "d", "mode": "per_window", "x": 1});
        assert!(
            decode_function(&extra)
                .unwrap_err()
                .message
                .contains("\"x\"")
        );
        let missing = json!({"module": "m", "name": "f", "mode": "per_window"});
        assert!(
            decode_function(&missing)
                .unwrap_err()
                .message
                .contains("\"digest\"")
        );
    }

    #[test]
    fn a_window_geometry_refuses_is_refused() {
        let bucket = json!({"anchors": {"instant": {}}, "body": "bucket"});
        assert_eq!(decode_window(&bucket).unwrap_err().field, "window");
    }
}
