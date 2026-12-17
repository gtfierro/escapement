//! The canonical encoding of requests.

use crate::support::contract::requests;
use escapement::geometry::Interval;
use escapement::series::{Entry, Error, Request, RequestId, Row, Value, plan_from_text, plan_json};
use proptest::prelude::*;

proptest! {
    /// A request reads back as itself, and its encoding is unchanged by the
    /// round trip.
    #[test]
    fn encoding_round_trips(request in requests()) {
        let text = request.encode().unwrap();
        let back = Request::decode(&text).unwrap();
        prop_assert_eq!(&back, &request);
        prop_assert_eq!(back.encode().unwrap(), text);
    }

    /// Two requests that ask for different things have different encodings.
    #[test]
    fn encoding_tells_requests_apart(a in requests(), b in requests()) {
        if a != b {
            prop_assert_ne!(a.encode().unwrap(), b.encode().unwrap());
        }
    }

    /// Changing any row of a write changes its encoding: its time, its
    /// value, or whether it deletes.
    #[test]
    fn every_row_counts(request in requests(), pick in any::<prop::sample::Index>()) {
        let Request::Write { deletes, rows } = &request else { return Ok(()) };
        if rows.is_empty() {
            return Ok(());
        }
        let i = pick.index(rows.len());
        let before = request.encode().unwrap();
        let mut changed = rows.clone();
        changed[i].time = changed[i].time.wrapping_add(1);
        let later = Request::Write { deletes: deletes.clone(), rows: changed };
        prop_assert_ne!(later.encode().unwrap(), before.clone());
        let mut changed = rows.clone();
        changed[i].value = match &changed[i].value {
            None => Some(Value::Number(0.0)),
            Some(_) => None,
        };
        let other = Request::Write { deletes: deletes.clone(), rows: changed };
        prop_assert_ne!(other.encode().unwrap(), before);
    }
}

/// Signed zeros are kept apart: the encoding is of the bits a reading
/// stores.
#[test]
fn signed_zeros_differ() {
    let write = |x: f64| Request::Write {
        deletes: vec![],
        rows: vec![Row {
            stream: "s".into(),
            time: 1,
            value: Some(Value::Number(x)),
        }],
    };
    let (zero, negative) = (write(0.0).encode().unwrap(), write(-0.0).encode().unwrap());
    assert_ne!(zero, negative);
    let Request::Write { rows, .. } = Request::decode(&negative).unwrap() else {
        panic!("a write")
    };
    assert!(
        rows[0]
            .value
            .as_ref()
            .unwrap()
            .same_bits(&Value::Number(-0.0))
    );
}

#[test]
fn numbers_must_be_finite() {
    for x in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let request = Request::Write {
            deletes: vec![],
            rows: vec![Row {
                stream: "s".into(),
                time: 1,
                value: Some(Value::Number(x)),
            }],
        };
        assert!(matches!(request.encode(), Err(Error::NotFinite)));
    }
}

/// The tanks plan of the temporal-control compatibility fixture, as an
/// Acquirium-era client sends it: no activity bounds. `deploy-2` in that
/// fixture was admitted by the 0.5.0a4 candidate (`cf3ef9d`).
fn tanks_plan() -> serde_json::Value {
    use serde_json::json;
    let digest = "5ebe532baed908035b43f9209084177e1a70186ab95b0a79d01b784ab718b803";
    let function = |name: &str| json!({"module": "functions", "name": name, "digest": digest, "mode": "per_window"});
    let span =
        json!({"reach": {"span": {"before": 0, "after": 0}}, "reads": "bound", "driving": true});
    let (mut instances, mut bindings) = (vec![], vec![]);
    for (tank, probes) in [
        ("tank_a", &["probe_1", "probe_2"][..]),
        ("tank_b", &["probe_3"][..]),
    ] {
        instances.push(
            json!({"template": "tank_mean", "key": tank, "parameters": {},
            "annotations": null, "outputs": {"mean": format!("{tank}.mean")}}),
        );
        instances.push(json!({"template": "high_alarm", "key": tank,
            "parameters": {"limit": 25}, "annotations": null,
            "outputs": {"alarm": format!("{tank}.alarm")}}));
        for probe in probes {
            bindings.push(json!({"template": "tank_mean", "instance": tank,
                "role": "temperature", "stream": probe, "valid_from": null,
                "valid_to": null, "context": ""}));
        }
        bindings.push(json!({"template": "high_alarm", "instance": tank,
            "role": "temperature", "stream": format!("{tank}.mean"), "valid_from": null,
            "valid_to": null, "context": ""}));
    }
    json!({
        "templates": [
            {"id": "tank_mean", "annotations": null, "definition": {
                "function": function("mean_temperature"),
                "window": {"anchors": {"grid": {"origin": 0, "step": 60_000_000_000_i64}}, "body": "bucket"},
                "roles": {"temperature": span}, "ports": ["mean"]}},
            {"id": "high_alarm", "annotations": null, "definition": {
                "function": function("high_alarm"),
                "window": {"anchors": {"instant": {}}, "body": "point"},
                "roles": {"temperature": span}, "ports": ["alarm"]}},
        ],
        "instances": instances,
        "bindings": bindings,
    })
}

fn activation(plan: &serde_json::Value) -> Entry {
    let plan = plan_from_text(&plan.to_string()).unwrap();
    Entry::new(RequestId::new("admin", "deploy-2"), Request::Activate(plan)).unwrap()
}

/// An activation without bounds digests as the 0.5.0a4 candidate digested
/// it, so resending it returns its original receipt (`docs/execution.md`,
/// "The log"). The digest is the one that candidate stored in the
/// fixture's log.
#[test]
fn an_unbounded_activation_keeps_its_candidate_digest() {
    assert_eq!(
        activation(&tanks_plan()).digest(),
        "bd282eadd4a0259b2dc5cb64657808ef48a0f5154ac0eeb1964424a04b0d32b8"
    );
}

/// Bounds given as `null` are the omitted bounds: the same plan, encoding
/// and digest.
#[test]
fn null_bounds_are_omitted_bounds() {
    let mut plan = tanks_plan();
    for instance in plan["instances"].as_array_mut().unwrap() {
        instance["active_from"] = serde_json::Value::Null;
        instance["active_until"] = serde_json::Value::Null;
    }
    assert_eq!(
        activation(&plan).digest(),
        activation(&tanks_plan()).digest()
    );
}

/// Bounds are part of the request: they round-trip through the encoding,
/// and a bounded plan has a digest of its own.
#[test]
fn bounds_round_trip_and_change_the_digest() {
    let mut plan = tanks_plan();
    plan["instances"][0]["active_from"] = serde_json::json!(1_790_812_800_000_000_000_i64);
    plan["instances"][1]["active_until"] = serde_json::json!(1_793_491_200_000_000_000_i64);
    let entry = activation(&plan);
    let Request::Activate(decoded) = Request::decode(&entry.request().encode().unwrap()).unwrap()
    else {
        panic!("an activation");
    };
    let Request::Activate(sent) = entry.request() else {
        panic!("an activation");
    };
    assert_eq!(&decoded, sent);
    let ids: Vec<_> = decoded.instances.values().map(|i| i.active).collect();
    assert!(ids.contains(&Interval::new(1_790_812_800_000_000_000, i64::MAX)));
    assert!(ids.contains(&Interval::new(i64::MIN, 1_793_491_200_000_000_000)));
    assert_ne!(entry.digest(), activation(&tanks_plan()).digest());
    let json = plan_json(&decoded).to_string();
    assert_eq!(json.matches("active_from").count(), 1, "{json}");
    assert_eq!(json.matches("active_until").count(), 1, "{json}");
}
