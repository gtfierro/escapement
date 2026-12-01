//! The canonical encoding of requests.

use escapement::series::contract::requests;
use escapement::series::{Error, Request, Row, Value};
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
